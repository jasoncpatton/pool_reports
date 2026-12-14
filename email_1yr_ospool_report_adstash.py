"""OSPool 1-year summary report using adstash ES cluster for raw job data.

Daily totals are still read from localhost. Raw job data (users, resources,
projects, institution IDs) is read from a separate ES cluster configured
via --raw-es-index-config (JSON file with es_host, es_index, etc.).

Field names match the adstash ospool-ap-job-history mappings (all lowercase,
no .keyword suffix needed).
"""

from datetime import datetime, timedelta
from collections import OrderedDict
from string import ascii_uppercase
from pathlib import Path
from operator import itemgetter
from functools import lru_cache
import argparse
import json
import sys
import time
import elasticsearch
from elasticsearch_dsl import Search, Q, A
import xlsxwriter

from functions import (
    get_topology_project_data,
    get_topology_resource_data,
    get_institution_database,
    get_ospool_aps,
    OSPOOL_COLLECTORS,
    NON_OSPOOL_RESOURCES,
    send_email
)

NOW = datetime.now()

TO = ["ospool-reports@path-cc.io"]
DAYS = 365

OSPOOL_DAILY_TOTALS_INDEX = "daily_totals"
OSPOOL_DAILY_TOTALS_QUERY_ID = "OSG-schedd-job-history"
OSPOOL_DAILY_REPORT_PERIOD = "daily"

OSPOOL_APS = get_ospool_aps()

RESOURCE_DATA = get_topology_resource_data()
PROJECT_DATA = get_topology_project_data()
INSTITUTION_DB = get_institution_database()


# --- Painless runtime mapping scripts (adstash field names, no .keyword) ---

RESOURCE_NAME_SCRIPT_SRC = """
String res;
if (doc.containsKey("machineattrglidein_resourcename0") && doc["machineattrglidein_resourcename0"].size() > 0) {
    res = doc["machineattrglidein_resourcename0"].value;
} else if (doc.containsKey("match_exp_jobglidein_resourcename") && doc["match_exp_jobglidein_resourcename"].size() > 0) {
    res = doc["match_exp_jobglidein_resourcename"].value;
} else {
    res = "UNKNOWN";
}
emit(res);
"""

RAW_DATA_RUNTIME_MAPPINGS = {
    "ResourceNameFixed": {
        "type": "keyword",
        "script": {"source": RESOURCE_NAME_SCRIPT_SRC},
    },
}


# --- Reusable OSPool job filter (adstash field names, no .keyword) ---

IS_OSPOOL_JOB_FILTER = (
    (
        (Q("terms", ScheddName=list(OSPOOL_APS)) & ~Q("exists", field="LastRemotePool"))
        | Q("terms", LastRemotePool=list(OSPOOL_COLLECTORS))
    )
    & ~Q("terms", ResourceNameFixed=list(NON_OSPOOL_RESOURCES))
    & ~Q("terms", JobUniverse=[7, 12])
    & ~(Q("exists", field="TargetAnnexName") & Q("term", ResourceNameFixed="Local Job"))
)


def _epoch_seconds(value):
    """Normalize an ES date agg value to epoch seconds.

    When RecordTime is mapped as a date type, ES returns min/max agg values
    in epoch milliseconds. Detect and convert to seconds.
    """
    if value is None:
        return 0
    # Timestamps after year 2100 in seconds (~4.1e9) are likely milliseconds
    if value > 4_100_000_000:
        return value / 1000
    return value


# Workaround for incorrect institution mapping
FULLERTON_COLLEGE_FIX = {
    "osg-htc.org_iid_057bq1s94": "osg-htc.org_iid_md8sgbxite4u",
}


# --- ES connection ---

def connect_es(config):
    """Create an ES client from a config dict (matching JobAccounting convention)."""
    es_host = config.get("es_host", "localhost:9200")
    if ":" in es_host and len(es_host.split(":")) == 2:
        host, port = es_host.split(":")
        port = int(port)
    else:
        host = es_host
        port = 9200

    es_client = {"host": host, "port": port}

    es_user = config.get("es_user", "")
    es_pass = config.get("es_pass", "")
    if es_user and es_pass:
        es_client["http_auth"] = (es_user, es_pass)

    if config.get("es_url_prefix"):
        es_client["url_prefix"] = config["es_url_prefix"]

    if config.get("es_use_https"):
        es_client["use_ssl"] = True
        es_client["verify_certs"] = True
        if config.get("es_ca_certs"):
            es_client["ca_certs"] = str(config["es_ca_certs"])

    return elasticsearch.Elasticsearch([es_client])


# --- Query construction ---

def get_daily_totals_search(client, start_dt, end_dt):
    search = Search(using=client, index=OSPOOL_DAILY_TOTALS_INDEX) \
        .extra(size=0, track_scores=False) \
        .filter("range", date={
            "gte": start_dt.strftime("%Y-%m-%d"),
            "lt": end_dt.strftime("%Y-%m-%d"),
        }) \
        .filter("term", query=OSPOOL_DAILY_TOTALS_QUERY_ID) \
        .filter("term", report_period=OSPOOL_DAILY_REPORT_PERIOD)

    search.aggs.metric("total_jobs", "sum", field="num_uniq_job_ids", missing=0)
    search.aggs.metric("core_hours", "sum", field="all_cpu_hours", missing=0)
    search.aggs.metric("files_transferred", "sum", field="total_files_xferd", missing=0)
    search.aggs.metric("osdf_files_transferred", "sum", field="osdf_files_xferd", missing=0)

    return search


def get_raw_data_search(client, index, start_dt, end_dt):
    """Full raw data query with all aggregations (users, resources, projects, resource_ids)."""
    start_ts = int(start_dt.timestamp())
    end_ts = int(end_dt.timestamp())

    search = Search(using=client, index=index) \
        .extra(size=0, track_scores=False) \
        .extra(runtime_mappings=RAW_DATA_RUNTIME_MAPPINGS) \
        .filter("range", RecordTime={"gte": start_ts, "lt": end_ts, "format": "epoch_second"}) \
        .filter("range", RemoteWallClockTime={"gt": 0}) \
        .query(IS_OSPOOL_JOB_FILTER)

    search.aggs.bucket("users", "terms", field="User", missing="UNKNOWN", size=1024)

    resources_agg = A("terms", field="ResourceNameFixed", missing="UNKNOWN", size=1024)
    resources_agg.metric("last_seen", "max", field="RecordTime")
    resources_agg.metric("first_seen", "min", field="RecordTime")
    search.aggs.bucket("resources", resources_agg)

    projects_agg = A("terms", field="ProjectName", missing="UNKNOWN", size=1024)
    projects_agg.metric("last_seen", "max", field="RecordTime")
    projects_agg.metric("first_seen", "min", field="RecordTime")
    search.aggs.bucket("projects", projects_agg)

    resource_ids_agg = A("terms", field="machineattrosg_institution_id0", missing="UNKNOWN", size=1024)
    resource_ids_agg.metric("last_seen", "max", field="RecordTime")
    resource_ids_agg.metric("first_seen", "min", field="RecordTime")
    search.aggs.bucket("resource_ids", resource_ids_agg)

    return search


def get_institution_data_search(client, index, start_dt, end_dt):
    """Stripped-down raw data query with only institution-related aggregations."""
    start_ts = int(start_dt.timestamp())
    end_ts = int(end_dt.timestamp())

    search = Search(using=client, index=index) \
        .extra(size=0, track_scores=False) \
        .extra(runtime_mappings=RAW_DATA_RUNTIME_MAPPINGS) \
        .filter("range", RecordTime={"gte": start_ts, "lt": end_ts, "format": "epoch_second"}) \
        .filter("range", RemoteWallClockTime={"gt": 0}) \
        .query(IS_OSPOOL_JOB_FILTER)

    search.aggs.bucket("resources", "terms", field="ResourceNameFixed", missing="UNKNOWN", size=1024)
    search.aggs.bucket("projects", "terms", field="ProjectName", missing="UNKNOWN", size=1024)
    search.aggs.bucket("resource_ids", "terms", field="machineattrosg_institution_id0", missing="UNKNOWN", size=1024)

    return search


def execute_async(es, search, poll_interval=10):
    """Submit an async search and poll until complete.

    Uses ES async search API so queries run server-side without a client
    timeout. Prints shard progress to stderr while waiting.
    """
    response = es.async_search.submit(
        index=search._index,
        body=search.to_dict(),
        wait_for_completion_timeout="0ms",
        keep_on_completion=True,
        keep_alive="1h",
    )
    search_id = response["id"]
    start_time = time.monotonic()

    try:
        while True:
            result = es.async_search.get(id=search_id, keep_alive="1h")
            if not result["is_running"]:
                break
            elapsed = time.monotonic() - start_time
            shards = result.get("response", {}).get("_shards", {})
            total = shards.get("total", 0)
            done = shards.get("successful", 0) + shards.get("skipped", 0)
            if total:
                print(f"Query running... {done}/{total} shards ({done / total * 100:.0f}%) [{elapsed:.0f}s elapsed]", file=sys.stderr)
            else:
                print(f"Query running... [{elapsed:.0f}s elapsed]", file=sys.stderr)
            time.sleep(poll_interval)
    except KeyboardInterrupt:
        print("\nInterrupted, cancelling query...", file=sys.stderr)
        es.async_search.delete(id=search_id)
        raise

    elapsed = time.monotonic() - start_time
    print(f"Query complete in {elapsed:.0f}s", file=sys.stderr)
    es.async_search.delete(id=search_id)
    return search._response_class(search, result["response"])


# --- Timestamps ---

def get_timestamps(offset_days=0):
    dates = OrderedDict()

    def prev_month(dt, end_day):
        (year, month, day,) = dt.timetuple()[0:3]
        if month == 1:
            year -= 1
            month = 12
        else:
            month -= 1
        if month in {9, 4, 6, 11} and day > 30:
            day = 30
        elif month == 2 and day > 28:
            day = 28
        else:
            day = end_day
        return datetime(year, month, day)

    dt_end = datetime(*NOW.timetuple()[0:3]) - timedelta(days=offset_days)
    dt_end_day = dt_end.day
    dt_stop = dt_end - timedelta(days=DAYS)
    while dt_end > dt_stop:
        dt_start = prev_month(dt_end, dt_end_day)
        datestr = f"{dt_start.strftime('%Y-%m-%d')}"
        dates[datestr] = (dt_start, dt_end,)
        dt_end = dt_start

    return dates


# --- Institution mapping ---

# Only need the printed output once per institution lookup
@lru_cache(maxsize=256)
def is_r1_institution(institution_id, lookup_type="Unknown", lookup_name="Unknown"):
    '''Only return True or False if a Carnegie classification exists, otherwise None'''
    r1_research_activity = "Research 1: Very High Spending and Doctorate Production"

    if not institution_id:
        print(f"No institution ID passed (for {lookup_type} {lookup_name})")
    elif not institution_id in INSTITUTION_DB:
        print(f"Institution ID {institution_id} not in database (for {lookup_type} {lookup_name})")
    elif INSTITUTION_DB[institution_id].get("carnegie_metadata") is None:
        print(f"Institution ID {institution_id} ({INSTITUTION_DB[institution_id]['name']}) does not have Carnegie metadata (for {lookup_type} {lookup_name})")
    elif not {"classification2021", "classification2025"} & INSTITUTION_DB[institution_id]["carnegie_metadata"].keys():
        print(f"Institution ID {institution_id} ({INSTITUTION_DB[institution_id]['name']}) does not have a Carnegie classification (for {lookup_type} {lookup_name})")
    else:
        research_activity = INSTITUTION_DB[institution_id]["carnegie_metadata"].get("classification2025")
        return research_activity == r1_research_activity


def resolve_contributing_institution(key):
    """Map a resource or resource_id bucket key to (institution_name, short_id).

    Returns None if the key cannot be mapped to a known institution.
    """
    key = FULLERTON_COLLEGE_FIX.get(key, key)
    if "osg-htc.org_" in key:
        short_id = key.split("_")[-1]
        inst = INSTITUTION_DB.get(short_id, {})
        name = inst.get("name")
        if name and name.upper() != "UNKNOWN":
            return (name, short_id)
    else:
        resource = RESOURCE_DATA.get(key.lower(), {})
        name = resource.get("institution")
        inst_id = resource.get("institution_id", "")
        if name and name.upper() != "UNKNOWN":
            short_id = INSTITUTION_DB.get(inst_id, {}).get("id_short") or inst_id.split("/")[-1]
            return (name, short_id)
    return None


def resolve_benefiting_institution(project_key):
    """Map a project bucket key to (institution_name, short_id).

    Returns None if the project cannot be mapped to a known institution.
    """
    project_info = PROJECT_DATA.get(project_key.lower())
    if project_info is None:
        return None
    inst_id = project_info.get("institution_id") or ""
    short_id = INSTITUTION_DB.get(inst_id, {}).get("id_short") or inst_id.split("/")[-1]
    return (project_info["institution"], short_id)


def _institution_name(short_id):
    """Look up the display name for an institution short ID."""
    return INSTITUTION_DB.get(short_id, {}).get("name", short_id)


def extract_institution_dicts(response):
    """Extract institution name dicts from an institution data query response.

    Returns a dict of {category: {institution_name: last_seen_ts, ...}}.
    """
    institutions_contrib = {}
    institutions_benefit = {}
    non_r1_institutions_contrib = {}
    non_r1_institutions_benefit = {}

    for bucket in list(response.aggregations.resources.buckets) + list(response.aggregations.resource_ids.buckets):
        if bucket.key == "UNKNOWN":
            continue
        result = resolve_contributing_institution(bucket.key)
        if result is None:
            continue
        name, short_id = result
        institutions_contrib[short_id] = max(institutions_contrib.get(short_id, 0), bucket.doc_count)
        if is_r1_institution(short_id, lookup_type="resource", lookup_name=name) is False:
            non_r1_institutions_contrib[short_id] = institutions_contrib[short_id]

    for bucket in response.aggregations.projects.buckets:
        if bucket.key.lower() in {"", "unknown"}:
            continue
        result = resolve_benefiting_institution(bucket.key)
        if result is None:
            continue
        name, short_id = result
        institutions_benefit[short_id] = max(institutions_benefit.get(short_id, 0), bucket.doc_count)
        if short_id and is_r1_institution(short_id, lookup_type="project", lookup_name=bucket.key.lower()) is False:
            non_r1_institutions_benefit[short_id] = institutions_benefit[short_id]

    return {
        "institutions_benefit": institutions_benefit,
        "institutions_contrib": institutions_contrib,
        "non_r1_institutions_benefit": non_r1_institutions_benefit,
        "non_r1_institutions_contrib": non_r1_institutions_contrib,
    }


# --- Week-over-week institution diff ---

def fetch_previous_snapshot(es, index, days_ago=7):
    """Fetch a previous institution/project snapshot from the snapshot ES index.

    Returns the snapshot doc dict, or None if not found.
    """
    target_date = (NOW - timedelta(days=days_ago)).strftime("%Y-%m-%d")
    try:
        result = es.get(index=index, id=target_date)
        print(f"Fetched previous snapshot from {index}/{target_date}", file=sys.stderr)
        return result["_source"]
    except elasticsearch.exceptions.NotFoundError:
        print(f"No previous snapshot found at {index}/{target_date}", file=sys.stderr)
        return None


def compute_snapshot_diff(total_datasets, prev_snapshot):
    """Compute added/dropped institutions and projects vs. a previous snapshot."""
    diff = {}

    for category in ("institutions_benefit", "institutions_contrib"):
        current = set(total_datasets[category])
        previous = set(prev_snapshot.get(category, []))
        diff[category] = {"added": current - previous, "dropped": previous - current}

    # Non-R1 subsets: added/dropped only within the non-R1 sets
    for category in ("non_r1_institutions_benefit", "non_r1_institutions_contrib"):
        parent_category = category.replace("non_r1_", "")
        current = set(total_datasets[category])
        # Previous snapshot doesn't store non-R1 separately; recompute from parent
        previous_parent = set(prev_snapshot.get(parent_category, []))
        previous_non_r1 = {sid for sid in previous_parent
                           if is_r1_institution(sid) is False}
        diff[category] = {"added": current - previous_non_r1, "dropped": previous_non_r1 - current}

    # Projects: compare topology-cased names
    current_projects = set()
    for project_key in total_datasets["projects"]:
        project_data = PROJECT_DATA.get(project_key)
        if project_data is not None:
            current_projects.add(project_data["name"])
        else:
            current_projects.add(project_key)
    previous_projects = set(prev_snapshot.get("projects", []))
    diff["projects"] = {"added": current_projects - previous_projects, "dropped": previous_projects - current_projects}

    return diff


# --- Main data processing ---

def get_monthly_docs(daily_totals_es, raw_es, raw_index):

    docs = OrderedDict()
    timestamps = get_timestamps()

    bucket_names = ["users", "projects", "institutions_contrib", "institutions_benefit"]
    set_names = ["non_r1_institutions_contrib", "non_r1_institutions_benefit"]
    sum_names = ["total_jobs", "core_hours", "files_transferred", "osdf_files_transferred"]
    count_names = ["unmapped_projects", "unmapped_institutions"]
    intersections = {
        "institutions_intersect": ("institutions_contrib", "institutions_benefit",),
        "non_r1_institutions_intersect": ("non_r1_institutions_contrib", "non_r1_institutions_benefit",),
    }
    unions = {
        "institutions_union": ("institutions_contrib", "institutions_benefit",),
        "non_r1_institutions_union": ("non_r1_institutions_contrib", "non_r1_institutions_benefit",),
    }
    fractions = {
        "file_transfers_per_job": ("files_transferred", "total_jobs"),
        "pct_institutions_union_non_r1": ("non_r1_institutions_union", "institutions_union"),
        "pct_institutions_intersect": ("institutions_intersect", "institutions_union"),
    }

    docs["TOTAL"] = {name: 0. for name in sum_names + count_names}
    docs["TOTAL"]["date"] = "TOTAL"
    institution_categories = {"institutions_contrib", "institutions_benefit",
                              "non_r1_institutions_contrib", "non_r1_institutions_benefit"}
    total_datasets = {}
    for name in bucket_names + set_names + count_names:
        total_datasets[name] = {} if name in institution_categories else set()

    unmapped_resources = {}
    undefined_resources_last_seen = 0
    unmapped_projects = {}
    undefined_projects_last_seen = 0

    for datestr, (start_dt, end_dt,) in timestamps.items():
        docs[datestr] = {"date": datestr}
        start_ts = int(start_dt.timestamp())

        # Daily totals query (localhost)
        response = execute_async(daily_totals_es, get_daily_totals_search(daily_totals_es, start_dt, end_dt))

        for sum_name in sum_names:
            value = getattr(response.aggregations, sum_name).value or 0.
            docs[datestr][sum_name] = value
            docs["TOTAL"][sum_name] += value

        for count_name in count_names:
            if count_name not in docs["TOTAL"]:
                docs["TOTAL"][count_name] = 0
            docs[datestr][count_name] = 0

        # Raw data query (adstash cluster)
        raw_datasets = {name: set() for name in bucket_names + set_names}
        response = execute_async(raw_es, get_raw_data_search(raw_es, raw_index, start_dt, end_dt))

        for bucket_name in bucket_names:
            if bucket_name == "institutions_benefit":
                continue
            if bucket_name == "institutions_contrib":
                buckets = list(response.aggregations.resources.buckets) + list(response.aggregations.resource_ids.buckets)
            else:
                buckets = getattr(response.aggregations, bucket_name).buckets

            for bucket in buckets:
                if bucket_name == "institutions_contrib":
                    if bucket.key == "UNKNOWN":
                        undefined_resources_last_seen = max(undefined_resources_last_seen, _epoch_seconds(bucket.last_seen.value))
                        continue
                    result = resolve_contributing_institution(bucket.key)
                    if result is None:
                        if bucket.key not in unmapped_resources:
                            print(f"Unmapped resource: {bucket.key}")
                            unmapped_resources[bucket.key] = 0
                        unmapped_resources[bucket.key] = max(unmapped_resources[bucket.key], _epoch_seconds(bucket.last_seen.value))
                        continue
                    name, short_id = result
                    value = short_id
                    bucket_first_seen = _epoch_seconds(bucket.first_seen.value) or start_ts
                    if is_r1_institution(short_id, lookup_type="resource", lookup_name=name) is False:
                        raw_datasets["non_r1_institutions_contrib"].add(short_id)
                        total_datasets["non_r1_institutions_contrib"][short_id] = min(
                            total_datasets["non_r1_institutions_contrib"].get(short_id, bucket_first_seen), bucket_first_seen)
                elif bucket_name == "users" and '@' in bucket.key:
                    user = bucket.key.split("@", maxsplit=1)[0]
                    value = user.lower()
                elif bucket_name == "projects":
                    project = bucket.key.lower()
                    result = resolve_benefiting_institution(bucket.key)
                    if result is not None:
                        inst_name, short_id = result
                        bucket_first_seen = _epoch_seconds(bucket.first_seen.value) or start_ts
                        raw_datasets["institutions_benefit"].add(short_id)
                        total_datasets["institutions_benefit"][short_id] = min(
                            total_datasets["institutions_benefit"].get(short_id, bucket_first_seen), bucket_first_seen)
                        if short_id and is_r1_institution(short_id, lookup_type="project", lookup_name=project) is False:
                            raw_datasets["non_r1_institutions_benefit"].add(short_id)
                            total_datasets["non_r1_institutions_benefit"][short_id] = min(
                                total_datasets["non_r1_institutions_benefit"].get(short_id, bucket_first_seen), bucket_first_seen)
                    if bucket.key == "UNKNOWN":
                        undefined_projects_last_seen = max(undefined_projects_last_seen, _epoch_seconds(bucket.last_seen.value))
                        docs[datestr]["unmapped_projects"] += bucket.doc_count
                        docs["TOTAL"]["unmapped_projects"] += bucket.doc_count
                    elif project not in PROJECT_DATA:
                        if project not in unmapped_projects:
                            print(f"Unmapped project: {bucket.key}")
                            unmapped_projects[bucket.key] = 0
                        unmapped_projects[bucket.key] = max(unmapped_projects[bucket.key], _epoch_seconds(bucket.last_seen.value))
                        docs[datestr]["unmapped_institutions"] += bucket.doc_count
                        docs["TOTAL"]["unmapped_institutions"] += bucket.doc_count
                    value = project
                else:
                    value = bucket.key.lower()
                if value.lower() in {"", "unknown"}:
                    continue
                raw_datasets[bucket_name].add(value)
                if bucket_name in institution_categories:
                    bucket_first_seen = _epoch_seconds(bucket.first_seen.value) or start_ts
                    total_datasets[bucket_name][value] = min(
                        total_datasets[bucket_name].get(value, bucket_first_seen), bucket_first_seen)
                else:
                    total_datasets[bucket_name].add(value)
            docs[datestr][bucket_name] = len(raw_datasets[bucket_name])
            if bucket_name == "projects":
                docs[datestr]["institutions_benefit"] = len(raw_datasets["institutions_benefit"])

        for set_name in set_names:
            docs[datestr][set_name] = len(raw_datasets[set_name])

        for intersection_name, intersection_items in intersections.items():
            docs[datestr][intersection_name] = len(set.intersection(*(raw_datasets[set_name] for set_name in intersection_items)))

        for union_name, union_items in unions.items():
            docs[datestr][union_name] = len(set.union(*(raw_datasets[set_name] for set_name in union_items)))

        for fraction_name, fraction_items in fractions.items():
            docs[datestr][fraction_name] = docs[datestr][fraction_items[0]] / max(docs[datestr][fraction_items[1]], 1)

    for bucket_name in bucket_names:
        print(f"{bucket_name}:")
        if bucket_name in institution_categories:
            display_values = sorted((_institution_name(sid), sid) for sid in total_datasets[bucket_name])
            for i, (display_name, sid) in enumerate(display_values):
                print(f"\t{i+1}. {display_name} ({sid})")
        else:
            for i, value in enumerate(sorted(list(total_datasets[bucket_name]))):
                print(f"\t{i+1}. {value}")
        docs["TOTAL"][bucket_name] = len(total_datasets[bucket_name])

    for set_name in set_names:
        docs["TOTAL"][set_name] = len(total_datasets[set_name])

    for intersection_name, intersection_items in intersections.items():
        keys = set.intersection(*(set(total_datasets[name]) for name in intersection_items))
        total_datasets[intersection_name] = keys
        docs["TOTAL"][intersection_name] = len(keys)

    for union_name, union_items in unions.items():
        keys = set.union(*(set(total_datasets[name]) for name in union_items))
        total_datasets[union_name] = keys
        docs["TOTAL"][union_name] = len(keys)

    for fraction_name, fraction_items in fractions.items():
        docs["TOTAL"][fraction_name] = docs["TOTAL"][fraction_items[0]] / max(docs["TOTAL"][fraction_items[1]], 1)

    total_datasets["unmapped_resources"] = unmapped_resources
    total_datasets["unmapped_projects"] = unmapped_projects

    return docs, total_datasets


# --- Output ---

def write_xlsx_html(docs, total_datasets, xlsx_file, snapshot_diff=None, prev_snapshot_date=None):
    headers = OrderedDict([
        ("Month Starting", "date"),
        ("Jobs Completed", "total_jobs"),
        ("Core Hours", "core_hours"),
        ("Files Transferred", "files_transferred"),
        ("OSDF Files Transferred", "osdf_files_transferred"),
        ("File Transfers per Job", "file_transfers_per_job"),
        ("Unique Users", "users"),
        ("Unique Projects", "projects"),
        ("Total Institutions Benefit or Contrib", "institutions_union"),
        ("% Institutions Non-R1", "pct_institutions_union_non_r1"),
        ("% Institutions Benefit and Contrib", "pct_institutions_intersect"),
        ("Unique Institutions Benefiting", "institutions_benefit"),
        ("Non-R1 Institutions Benefiting", "non_r1_institutions_benefit"),
        ("Unique Institutions Contributing", "institutions_contrib"),
        ("Non-R1 Institutions Contributing", "non_r1_institutions_contrib"),
        ("Unique Institutions Benefit and Contrib", "institutions_intersect"),
        ("Non-R1 Institutions Benefit and Contrib", "non_r1_institutions_intersect"),
        ("Unknown Project Jobs", "unmapped_projects"),
        ("Unknown Project Institution Jobs", "unmapped_institutions"),
    ])
    dbl_letters = [f"A{x}" for x in ascii_uppercase]
    col_ids = OrderedDict(zip(list(headers.values()), list(ascii_uppercase) + dbl_letters))

    workbook = xlsxwriter.Workbook(str(xlsx_file))
    worksheet = workbook.add_worksheet()

    html = '<html><head></head><body><table style="border-collapse: collapse">\n'

    header_format = workbook.add_format({"text_wrap": True, "align": "center"})
    date_format = workbook.add_format({"num_format": "yyyy-mm-dd"})
    int_format = workbook.add_format({"num_format": "#,##0"})
    float_format = workbook.add_format({"num_format": "#,##0.00"})
    pct_format = workbook.add_format({"num_format": "0.00%"})
    row = 0
    html += "<tr>"
    for col, header in enumerate(headers):
        html += f'<th style="border: 1px solid black">{header}</th>'
        worksheet.write(row, col, header, header_format)
    html += "</tr>\n"
    for i, doc in enumerate(docs):
        row = i+1
        html += "<tr>"
        for col, col_name in enumerate(headers):
            if not (headers[col_name] in doc):
                html += '<td style="border: 1px solid black"></td>'
                worksheet.write(row, col, "")
            elif (headers[col_name] == "date" and row == 1):  # TOTAL column
                html += '<td style="border: 1px solid black">TOTAL</td>'
                worksheet.write(row, col, "TOTAL")
            elif (headers[col_name] == "date"):
                date_str = doc[headers[col_name]]
                date = datetime.strptime(date_str, "%Y-%m-%d")
                html += f'<td style="border: 1px solid black">{date_str}</td>'
                worksheet.write(row, col, date, date_format)
            elif (headers[col_name] == "file_transfers_per_job"):
                html += f'<td style="text-align: right; border: 1px solid black">{float(doc[headers[col_name]]):,.2f}</td>'
                worksheet.write(row, col, doc[headers[col_name]], float_format)
            elif (headers[col_name] in {"pct_institutions_union_non_r1", "pct_institutions_intersect"}):
                html += f'<td style="text-align: right; border: 1px solid black">{float(doc[headers[col_name]]):,.2%}</td>'
                worksheet.write(row, col, doc[headers[col_name]], pct_format)
            else:
                html += f'<td style="text-align: right; border: 1px solid black">{int(doc[headers[col_name]]):,}</td>'
                worksheet.write(row, col, doc[headers[col_name]], int_format)
        html += "</tr>\n"

    worksheet.set_row(0, 30)
    worksheet.set_column(f"{col_ids['date']}:{col_ids['date']}", 10)
    worksheet.set_column(f"{col_ids['total_jobs']}:{col_ids['osdf_files_transferred']}", 13)
    worksheet.set_column(f"{col_ids['users']}:{col_ids['non_r1_institutions_intersect']}", 9)

    workbook.close()

    html += "</table>"

    # Week-over-week diff summary table
    if prev_snapshot_date is not None:
        cell = 'style="border: 1px solid black; padding: 4px 8px"'
        num_cell = 'style="border: 1px solid black; padding: 4px 8px; text-align: right"'
        html += f'<h2>Week-over-week changes (vs. {prev_snapshot_date})</h2>'
        html += '<table style="border-collapse: collapse">\n'
        html += f"<tr><th {cell}>Institutions</th><th {cell}>Benefiting</th><th {cell}>Contributing</th><th {cell}>Projects</th></tr>\n"
        if snapshot_diff is None:
            html += f"<p>No snapshot found for {prev_snapshot_date}</p>"
        else:
            n_benefit_added = len(snapshot_diff["institutions_benefit"]["added"])
            n_benefit_dropped = len(snapshot_diff["institutions_benefit"]["dropped"])
            n_contrib_added = len(snapshot_diff["institutions_contrib"]["added"])
            n_contrib_dropped = len(snapshot_diff["institutions_contrib"]["dropped"])
            n_projects_added = len(snapshot_diff["projects"]["added"])
            n_projects_dropped = len(snapshot_diff["projects"]["dropped"])
            html += f'<tr><td {cell}>Added this week</td>'
            html += f'<td {num_cell}>{n_benefit_added}</td>'
            html += f'<td {num_cell}>{n_contrib_added}</td>'
            html += f'<td {num_cell}>{n_projects_added}</td></tr>\n'
            html += f'<tr><td {cell}>Last time active week of {prev_snapshot_date}</td>'
            html += f'<td {num_cell}>{n_benefit_dropped}</td>'
            html += f'<td {num_cell}>{n_contrib_dropped}</td>'
            html += f'<td {num_cell}>{n_projects_dropped}</td></tr>\n'
        html += "</table>"

    # Week-over-week diff lists (benefiting, contributing, projects)
    non_r1_benefit = set(total_datasets["non_r1_institutions_benefit"])
    non_r1_contrib = set(total_datasets["non_r1_institutions_contrib"])

    if prev_snapshot_date is not None:
        if snapshot_diff is None:
            html += f"<h3>Benefiting institutions added this week</h3><p>No snapshot found for {prev_snapshot_date}</p>"
            html += f"<h3>Institutions no longer benefiting in the past year</h3><p>No snapshot found for {prev_snapshot_date}</p>"
            html += f"<h3>Contributing institutions added this week</h3><p>No snapshot found for {prev_snapshot_date}</p>"
            html += f"<h3>Institutions no longer contributing in the past year</h3><p>No snapshot found for {prev_snapshot_date}</p>"
            html += f"<h3>Projects added this week</h3><p>No snapshot found for {prev_snapshot_date}</p>"
            html += f"<h3>Projects no longer running in the past year</h3><p>No snapshot found for {prev_snapshot_date}</p>"
        else:
            # Benefiting institutions diff
            added = sorted(snapshot_diff["institutions_benefit"]["added"], key=_institution_name)
            dropped = sorted(snapshot_diff["institutions_benefit"]["dropped"], key=_institution_name)
            html += "<h3>Benefiting institutions added this week (Non-R1 in <strong>bold</strong>)</h3>"
            if added:
                html += "<ol>"
                for sid in added:
                    name = _institution_name(sid)
                    bold = ("<strong>", "</strong>",) if sid in non_r1_benefit else ("", "",)
                    html += f"<li>{bold[0]}{name}{bold[1]}</li>"
                html += "</ol>"
            else:
                html += "<p>No differences found from previous report</p>"
            html += "<h3>Institutions no longer benefiting in the past year</h3>"
            if dropped:
                html += "<ol>"
                for sid in dropped:
                    html += f"<li>{_institution_name(sid)}</li>"
                html += "</ol>"
            else:
                html += "<p>No differences found from previous report</p>"

            # Contributing institutions diff
            added = sorted(snapshot_diff["institutions_contrib"]["added"], key=_institution_name)
            dropped = sorted(snapshot_diff["institutions_contrib"]["dropped"], key=_institution_name)
            html += "<h3>Contributing institutions added this week (Non-R1 in <strong>bold</strong>)</h3>"
            if added:
                html += "<ol>"
                for sid in added:
                    name = _institution_name(sid)
                    bold = ("<strong>", "</strong>",) if sid in non_r1_contrib else ("", "",)
                    html += f"<li>{bold[0]}{name}{bold[1]}</li>"
                html += "</ol>"
            else:
                html += "<p>No differences found from previous report</p>"
            html += "<h3>Institutions no longer contributing in the past year</h3>"
            if dropped:
                html += "<ol>"
                for sid in dropped:
                    html += f"<li>{_institution_name(sid)}</li>"
                html += "</ol>"
            else:
                html += "<p>No differences found from previous report</p>"

            # Projects diff
            added = sorted(snapshot_diff["projects"]["added"])
            dropped = sorted(snapshot_diff["projects"]["dropped"])
            html += "<h3>Projects added this week</h3>"
            if added:
                html += "<ol>"
                for value in added:
                    html += f"<li>{value}</li>"
                html += "</ol>"
            else:
                html += "<p>No differences found from previous report</p>"
            html += "<h3>Projects no longer running in the past year</h3>"
            if dropped:
                html += "<ol>"
                for value in dropped:
                    html += f"<li>{value}</li>"
                html += "</ol>"
            else:
                html += "<p>No differences found from previous report</p>"

    # Full institution and project lists
    all_benefit = set(total_datasets["institutions_benefit"])
    html += "<h2>Benefiting institutions over the last year (Non-R1 in <strong>bold</strong>)</h2><ol>"
    sids = sorted(non_r1_benefit, key=_institution_name) + sorted(all_benefit - non_r1_benefit, key=_institution_name)
    for sid in sids:
        name = _institution_name(sid)
        bold = ("<strong>", "</strong>",) if sid in non_r1_benefit else ("", "",)
        html += f"<li>{bold[0]}{name}{bold[1]}</li>"
    html += "</ol>"

    all_contrib = set(total_datasets["institutions_contrib"])
    html += "<h2>Contributing institutions over the last year (Non-R1 in <strong>bold</strong>)</h2><ol>"
    sids = sorted(non_r1_contrib, key=_institution_name) + sorted(all_contrib - non_r1_contrib, key=_institution_name)
    for sid in sids:
        name = _institution_name(sid)
        bold = ("<strong>", "</strong>",) if sid in non_r1_contrib else ("", "",)
        html += f"<li>{bold[0]}{name}{bold[1]}</li>"
    html += "</ol>"

    html += "<h2>Intersection of benefiting and contributing institutions over the last year (Non-R1 in <strong>bold</strong>)</h2><ol>"
    non_r1_intersect = total_datasets["non_r1_institutions_intersect"]
    r1_intersect = total_datasets["institutions_intersect"] - non_r1_intersect
    sids = sorted(non_r1_intersect, key=_institution_name) + sorted(r1_intersect, key=_institution_name)
    for sid in sids:
        name = _institution_name(sid)
        bold = ("<strong>", "</strong>",) if sid in non_r1_intersect else ("", "",)
        html += f"<li>{bold[0]}{name}{bold[1]}</li>"
    html += "</ol>"

    html += "<h2>Projects that have run on the OSPool over the last year</h2><ol>"
    projects = sorted(list(total_datasets["projects"]))
    for value in projects:
        project_data = PROJECT_DATA.get(value)
        if project_data is not None:
            html += f"<li>{project_data['name']}</li>"
    for value in total_datasets["unmapped_projects"]:
        html += f"<li>Unmapped project: {value}</li>"
    html += "</ol>"

    html += "</body></html>"
    return html


def write_unmapped_dict(d: dict, text_file: Path):
    with text_file.open("w") as f:
        for value, last_seen in sorted(list(d.items()), key=itemgetter(1), reverse=True):
            f.write(f"{datetime.fromtimestamp(last_seen).strftime('%Y-%m-%d')} {value}\n")


def store_institution_snapshot(es, index, total_datasets):
    """Store a snapshot of institution short IDs and projects in ES."""
    # Resolve topology-cased project names
    projects = []
    for project_key in sorted(total_datasets["projects"]):
        project_data = PROJECT_DATA.get(project_key)
        if project_data is not None:
            projects.append(project_data["name"])
        else:
            projects.append(project_key)

    doc = {
        "@timestamp": NOW.isoformat(),
        "institutions_benefit": sorted(total_datasets["institutions_benefit"]),
        "institutions_contrib": sorted(total_datasets["institutions_contrib"]),
        "projects": projects,
    }

    doc_id = NOW.strftime("%Y-%m-%d")
    es.index(index=index, id=doc_id, document=doc)
    print(f"Stored institution snapshot to {index}/{doc_id}", file=sys.stderr)


def valid_date(date_str: str) -> datetime:
    try:
        return datetime.strptime(date_str, "%Y-%m-%d")
    except ValueError:
        raise argparse.ArgumentTypeError(f"Invalid date string, should match format YYYY-MM-DD: {date_str}")


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--to", action="append")
    parser.add_argument("--start", type=valid_date, default=None,
                        help="Start date (YYYY-MM-DD). Defaults to --end minus 365 days.")
    parser.add_argument("--end", type=valid_date, default=None,
                        help="End date (YYYY-MM-DD). Defaults to today.")
    parser.add_argument("--raw-es-index-config", type=Path, required=True,
                        help="JSON config file for the raw data ES cluster (es_host, es_index, es_user, es_pass, etc.)")
    parser.add_argument("--institutions-es-index-config", type=Path, default=None,
                        help="JSON config file for the institutions snapshot ES index (optional)")
    parser.add_argument("--smtp-server")
    parser.add_argument("--smtp-username")
    parser.add_argument("--smtp-password-file", type=Path)
    return parser.parse_args()


def main():
    global NOW, DAYS
    args = parse_args()
    to = args.to or TO

    if args.end is not None:
        NOW = args.end
    if args.start is not None:
        DAYS = (NOW - args.start).days

    # Daily totals from localhost
    daily_totals_es = elasticsearch.Elasticsearch()

    # Raw data from adstash cluster
    raw_config = json.loads(args.raw_es_index_config.read_text())
    if raw_config.get("es_password_file"):
        raw_config["es_pass"] = Path(raw_config.pop("es_password_file")).read_text().rstrip()
    raw_index = raw_config.pop("es_index")
    raw_es = connect_es(raw_config)

    # Institution snapshot ES (optional)
    inst_es = None
    inst_index = None
    if args.institutions_es_index_config:
        inst_config = json.loads(args.institutions_es_index_config.read_text())
        if inst_config.get("es_password_file"):
            inst_config["es_pass"] = Path(inst_config.pop("es_password_file")).read_text().rstrip()
        inst_index = inst_config.pop("es_index")
        inst_es = connect_es(inst_config)

    docs, total_datasets = get_monthly_docs(daily_totals_es, raw_es, raw_index)

    snapshot_diff = None
    prev_snapshot_date = (NOW - timedelta(days=7)).strftime("%Y-%m-%d")
    if inst_es is not None:
        prev_snapshot = fetch_previous_snapshot(inst_es, inst_index)
        if prev_snapshot is not None:
            snapshot_diff = compute_snapshot_diff(total_datasets, prev_snapshot)
        store_institution_snapshot(inst_es, inst_index, total_datasets)

    datestr = NOW.strftime("%Y-%m-%d")
    xlsx_file = Path() / "1year_summary" / f"{datestr}_OSPool_1Year_Summary.xlsx"
    unmapped_resources_file = Path() / "1year_summary" / f"{datestr}_OSPool_1Year_unmapped_resources.txt"
    unmapped_projects_file = Path() / "1year_summary" / f"{datestr}_OSPool_1Year_unmapped_projects.txt"
    html = write_xlsx_html(docs.values(), total_datasets, xlsx_file,
                           snapshot_diff=snapshot_diff,
                           prev_snapshot_date=prev_snapshot_date if inst_es is not None else None)
    write_unmapped_dict(total_datasets["unmapped_resources"], unmapped_resources_file)
    write_unmapped_dict(total_datasets["unmapped_projects"], unmapped_projects_file)
    subject = f"{datestr} OSPool 1-Year Summary"
    send_email(
        subject=subject,
        from_addr="accounting@chtc.wisc.edu",
        to_addrs=to,
        html=html,
        reply_to_addr="ospool-reports@path-cc.io",
        attachments=[xlsx_file, unmapped_resources_file, unmapped_projects_file],
        smtp_server=args.smtp_server,
        smtp_username=args.smtp_username,
        smtp_password_file=args.smtp_password_file,
    )

    with open("last_1yr_summary.html", "w") as f:
        f.write(html)


if __name__ == "__main__":
    main()
