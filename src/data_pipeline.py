from multiprocessing import current_process
from typing import Any
import pandas as pd
import sqlite3
from datetime import datetime, timedelta
import sys
from pathlib import Path
import requests
import os
from dotenv import load_dotenv
import time

start_time = time.time()

# Ensure local `src/` modules (like `tcx_to_csv.py`) are importable even when
# running this script from a different working directory.
_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))


from tcx_to_csv import process_tcx_files
from strava_client import StravaRateTracker

strava_api = StravaRateTracker(
    state_file=str(_THIS_DIR.parent / "data" / "processed" / "strava_rate_state.json")
)
 
PROJECT_ROOT = _THIS_DIR.parent  # run_performance_analysis/

load_dotenv(PROJECT_ROOT / "data" / ".env.txt")
env_path = PROJECT_ROOT / "data" / ".env.txt"
print("env file exists:", env_path.exists())
print("client id loaded:", os.getenv("STRAVA_CLIENT_ID") is not None)
print("client secret loaded:", os.getenv("STRAVA_CLIENT_SECRET") is not None)
print("refresh token loaded:", os.getenv("STRAVA_REFRESH_TOKEN") is not None)   

db_path = str(PROJECT_ROOT / "data" / "runs_summary.db")
conn = sqlite3.connect(db_path)

cursor = conn.cursor()

MODE = "full_reload" # "incremental" or "full_reload"
NIKE_MODE = "incremental" # "incremental" or "full_reload"; keep aligned with tcx_to_csv.MODE

if MODE == "incremental":
    cursor.execute(
    "SELECT MAX(timestamp) FROM clean_strava_data"
    )
    row = cursor.fetchone()
    last_sync = row[0] if row else None
    after_timestamp = last_sync
    after_timestamp = pd.to_datetime(after_timestamp)
else:
    last_sync = None
    after_timestamp = None

if last_sync:
    last_sync = pd.to_datetime(last_sync)

print("LAST SYNC:", last_sync, type(last_sync))
 
def get_access_token():
    response = requests.post('https://www.strava.com/oauth/token', data={
        'client_id': os.getenv('STRAVA_CLIENT_ID'),
        'client_secret': os.getenv('STRAVA_CLIENT_SECRET'),
        'refresh_token': os.getenv('STRAVA_REFRESH_TOKEN'),
        'grant_type': 'refresh_token'
    })
    payload = response.json()
    if 'access_token' not in payload:
        print("Strava token error:", response.status_code, payload)
    return payload['access_token']

def get_activities(access_token, after_timestamp, conn):
    activities = []
    activity_details_list = []
    current_prs_df = pd.DataFrame()
    all_best_efforts = []
    page = 1
    detail_requests = 0
    max_detail_requests = 5
    detail_request_cap_logged = False

    if MODE == 'incremental':
        conn.execute("""CREATE TABLE IF NOT EXISTS processed_activities (id INTEGER PRIMARY KEY)""")

        processed_activities_df = pd.read_sql("""
            SELECT id
            FROM processed_activities
        """, conn)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS processed_activity_detail_ids (id INTEGER PRIMARY KEY)""")
        
        processed_activity_detail_ids_df = pd.read_sql("""
            SELECT id
            FROM processed_activity_detail_ids
        """, conn)

        conn.commit()
    else:
        conn.execute("DROP TABLE IF EXISTS processed_activities")

        conn.execute("DROP TABLE IF EXISTS strava_raw")

        conn.execute("DROP TABLE IF EXISTS clean_strava_data")

        conn.execute("CREATE TABLE processed_activities (id INTEGER PRIMARY KEY)")
        
        processed_activities_df = pd.read_sql("""
            SELECT id
            FROM processed_activities
        """, conn)

        conn.execute("DROP TABLE IF EXISTS processed_activity_detail_ids")
        
        conn.execute("CREATE TABLE processed_activity_detail_ids (id INTEGER PRIMARY KEY)")
        
        processed_activity_detail_ids_df = pd.read_sql("""
            SELECT id
            FROM processed_activity_detail_ids
        """, conn) 

        conn.commit()

    print("FILTER:", after_timestamp)

    while True:
        response = strava_api.get(
            'https://www.strava.com/api/v3/athlete/activities',
            headers={'Authorization': f'Bearer {access_token}'},
            params={'per_page': 200, 'page': page}
        )
        
        print(f"RESPONSE STATUS CODE: {response.status_code}")

        data = response.json()

        print(f"data container length: {len(data)}")
        print(f"data container type: {type(data)}")

        if not isinstance(data, list):
            print("Strava error payload:", data)
            break

        if not data:
            break

        print(f"PAGE {page} LENGTH:", len(data))           

# expected strava_raw db schema
        strava_raw_schema = {
            "resource_state",
            "athlete",
            "name",
            "distance",
            "moving_time",
            "elapsed_time",
            "total_elevation_gain",
            "type",
            "sport_type",
            "workout_type",
            "device_name",
            "tags",
            "id",
            "id_str",
            "start_date",
            "start_date_local",
            "timezone",
            "utc_offset",
            "location_city",
            "location_state",
            "location_country",
            "achievement_count",
            "kudos_count",
            "comment_count",
            "athlete_count",
            "photo_count",
            "map",
            "trainer",
            "commute",
            "manual",
            "private",
            "visibility",
            "flagged",
            "gear_id",
            "start_latlng",
            "end_latlng",
            "average_speed",
            "max_speed",
            "average_cadence",
            "average_watts",
            "max_watts",
            "weighted_average_watts",
            "device_watts",
            "kilojoules",
            "has_heartrate",
            "average_heartrate",
            "max_heartrate",
            "heartrate_opt_out",
            "display_hide_heartrate_option",
            "elev_high",
            "elev_low",
            "upload_id",
            "upload_id_str",
            "external_id",
            "from_accepted_tag",
            "pr_count",
            "total_photo_count",
            "has_kudoed",
            "suffer_score"   
        }

        # turn raw strava data into a set
        strava_raw_column_names = set()

        for activity in data:
            strava_raw_column_names.update(activity.keys())

        missing = strava_raw_schema - strava_raw_column_names
        unexpected = strava_raw_column_names - strava_raw_schema

        if missing:
            print("Expected columns missing:", sorted(missing))
        if unexpected:
            print("Unexpected columns:", sorted(unexpected))
            
        for act in data:
            if MODE == "incremental" and after_timestamp is not None:
                act_time = datetime.fromisoformat(
                    act['start_date_local'].replace('Z', '+00:00')
                ).replace(tzinfo=None)

                if act_time <= after_timestamp:
                    continue

            activity_id = act["id"]

            if act["type"] != 'Run':
                print("this activity is not a run! moving onto next activity")
                continue

            if detail_requests >= max_detail_requests:
                if not detail_request_cap_logged:
                    print(
                        f"Test detail-request cap reached ({max_detail_requests}); "
                        "continuing to collect activity pages without fetching more details."
                    )
                    detail_request_cap_logged = True
                continue

            activity_response = strava_api.get(
                f"https://www.strava.com/api/v3/activities/{activity_id}",
                headers={"Authorization": f"Bearer {access_token}"}
            )

            print(f"ACTIVITY_RESPONSE STATUS CODE: {activity_response.status_code}")
            print(f"Processing activity {activity_id}")

            activity_detail = activity_response.json()
            detail_requests += 1
            print(
                f"Strava rate usage: {strava_api.usage_15}/{strava_api.limit_15} "
                f"(15 min), {strava_api.usage_day}/{strava_api.limit_day} (daily)"
            )

            if activity_detail.get("best_efforts"):
                processed_activity_detail_ids_df_set = set(processed_activity_detail_ids_df)
                existing_detail_ids = set(
                    pd.read_sql("SELECT id FROM processed_activity_detail_ids", conn)["id"]
                )
                act_d = activity_detail["id"]
                if act_d in processed_activity_detail_ids_df_set:
                    act_d = activity_detail["id"]
                    print("This best effort is already logged!")
                else:
                    best_efforts_df = pd.DataFrame(activity_detail["best_efforts"])
                    best_efforts_df["activity_id"] = act_d
                    all_best_efforts.append(best_efforts_df)
                    new_detail_ids = processed_activity_detail_ids_df[
                        ~processed_activity_detail_ids_df["id"].isin(existing_detail_ids)
                    ]
                    new_detail_ids.to_sql(
                        "processed_activity_detail_ids", conn, if_exists="append", index=False
                    )
                    print(f"processed_activity_details_amt: {len(processed_activity_detail_ids_df)}")
                    print("Best effort logged")
            else:
                print("best_efforts is empty")                    
        

        print(f"activity_detail data type: {type(activity_details_list)}")
        print(f"tuple length: {len(activity_details_list)}")
        
        # filters data after the last sync date
        if MODE == "incremental" and after_timestamp is not None:
            filtered_data = []

            if not isinstance(data, list):
                print("Strava error payload:", data)
                break   # or raise

            processed_activities_set = set(processed_activities_df["id"])
            existing_activity_ids = set(
                pd.read_sql("SELECT id FROM processed_activities", conn)["id"]
            )
            for act in data:
                act_id = act["id"]
                if act_id in processed_activities_set:
                    print("This activity is already processed")
                else:
                    act_time = datetime.fromisoformat(
                        act['start_date_local'].replace('Z', '+00:00')
                    ).replace(tzinfo=None)

                    print("----")
                    print("ACTIVITY:", act_time)
                    print("LAST_SYNC", after_timestamp)
                    print("COMPARE:", act_time > after_timestamp if after_timestamp else "NO FILTER")

                    if act_time > after_timestamp:
                        filtered_data.append(act)                        
                    new_activity_ids = processed_activities_df[
                        ~processed_activities_df["id"].isin(existing_activity_ids)
                    ]
                    new_activity_ids.to_sql(
                        "processed_activities", conn, if_exists="append", index=False
                    )
            activities.extend(filtered_data)
            page += 1

        else:
            processed_activities_set = set(processed_activities_df["id"])
            existing_activity_ids = set(
                pd.read_sql("SELECT id FROM processed_activities", conn)["id"]
            )
            for act in data:
                act_id = act["id"]
                if act_id in processed_activities_set:
                    print(act_id)
                    print("This activity is already processed")
                else:
                    new_activity_ids = processed_activities_df[
                        ~processed_activities_df["id"].isin(existing_activity_ids)
                    ]
                    new_activity_ids.to_sql(
                        "processed_activities", conn, if_exists="append", index=False
                    )
            activities.extend(data)
            page += 1

# activity details resumable processing
    if MODE == "incremental":
        processed_activity_detail_ids_df_set = set(processed_activity_detail_ids_df["id"])
        existing_detail_ids = set(
            pd.read_sql("SELECT id FROM processed_activity_detail_ids", conn)["id"]
        )
        new_detail_ids = processed_activity_detail_ids_df[
            ~processed_activity_detail_ids_df["id"].isin(existing_detail_ids)
        ]

        for activity_id in processed_activities_df["id"]:
            print(activity_id)
            if detail_requests >= max_detail_requests:
                if not detail_request_cap_logged:
                    print(
                        f"Test detail-request cap reached ({max_detail_requests}); "
                        "continuing to collect activity pages without fetching more details."
                    )
                    detail_request_cap_logged = True
                continue
            if activity_id in processed_activity_detail_ids_df_set:
                print("This best effort is already logged!")
            else:
                activity_response = strava_api.get(
                    f"https://www.strava.com/api/v3/activities/{activity_id}",
                    headers={"Authorization": f"Bearer {access_token}"}
                )

                print(f"ACTIVITY_RESPONSE STATUS CODE: {activity_response.status_code}")
                print(f"Processing activity {activity_id}")

                activity_detail = activity_response.json()
                detail_requests += 1
                print(
                    f"Strava rate usage: {strava_api.usage_15}/{strava_api.limit_15} "
                    f"(15 min), {strava_api.usage_day}/{strava_api.limit_day} (daily)"
                )

                if activity_detail.get("best_efforts"):
                    activity_id = activity_detail["id"]

                    best_efforts_df = pd.DataFrame(activity_detail["best_efforts"])
                    best_efforts_df["activity_id"] = activity_id
                    all_best_efforts.append(best_efforts_df)
                    new_detail_ids = processed_activity_detail_ids_df[
                        ~processed_activity_detail_ids_df["id"].isin(existing_detail_ids)
                    ]
                    new_detail_ids.to_sql(
                        "processed_activity_detail_ids", conn, if_exists="append", index=False
                    )
                    print(f"processed_activity_details_amt: {len(processed_activity_detail_ids_df)}")
                    print("Best effort logged")
                else:
                    print("best_efforts is empty")   
                    new_detail_ids = processed_activity_detail_ids_df[
                        ~processed_activity_detail_ids_df["id"].isin(existing_detail_ids)
                    ]
                    new_detail_ids.to_sql(
                        "processed_activity_detail_ids", conn, if_exists="append", index=False
                    )
                    print(f"processed_activity_details_amt: {len(processed_activity_detail_ids_df)}")

    if all_best_efforts:
        all_best_efforts = pd.concat(all_best_efforts, ignore_index=True)
        if not all_best_efforts.empty:
            current_prs_df = (
                all_best_efforts
                .sort_values("elapsed_time")
                .groupby("distance", as_index=False)
                .first()
            )
    return activities, activity_details_list, current_prs_df, missing, unexpected, processed_activities_df, processed_activity_detail_ids_df

def process_strava(activities, current_prs_df):
    strava_raw = pd.DataFrame(activities)

    if len(current_prs_df) > 0:
        current_prs_df = current_prs_df[[
        'id', 'name', 'elapsed_time', 'distance' 
        ]]
        current_prs_df["elapsed_time_minutes"] = current_prs_df["elapsed_time"] / 60
        current_prs_df["distance_miles"] = current_prs_df["distance"] / 1609.34
        current_prs_df["pace"] = current_prs_df["elapsed_time_minutes"] / current_prs_df["distance_miles"]
    else:
        print("current_prs_df is empty!")
        current_prs_df = pd.DataFrame(columns=[
            'id', 'name', 'elapsed_time', 'distance',
            'elapsed_time_minutes', 'distance_miles', 'pace'
        ])

    clean_strava_data = strava_raw.copy()

    # standardize columns
    clean_strava_data.columns = clean_strava_data.columns.astype(str)
    print(f"clean_strava_data columns dtypes: {clean_strava_data.columns.dtype}")

    clean_strava_data.columns = (
        clean_strava_data.columns
            .str.strip()
            .str.lower()
            .str.replace(" ", "_")
            .str.replace("-", "_")
    )

    # stable identifier for de-duping and DB joins
    if "id" not in clean_strava_data.columns:
        raise KeyError(f"Expected Strava 'id' field. Columns received: {list(clean_strava_data.columns)}")
    clean_strava_data["activity_id"] = clean_strava_data["id"]

    clean_strava_data['start_date_local'] = pd.to_datetime(
        clean_strava_data['start_date_local'],
        format= 'ISO8601',
    )
    clean_strava_data = clean_strava_data.rename(columns={
        'start_date_local':'timestamp', 
        'elapsed_time':'total_time_min',
        'distance':'distance_miles',
        'average_heartrate':'avg_hr_bpm',
        'max_heartrate':'max_hr_bpm',
        'sport_type':'activity_type',
        })
    clean_strava_data['activity_type'] = clean_strava_data['activity_type'].replace('Run','Running')
    clean_strava_data['source'] = 'Strava'

    # converted timestamp column from: timezone-aware -> timezone-native
    clean_strava_data['timestamp'] = clean_strava_data['timestamp'].dt.tz_localize(None)

    # standardized time units: seconds -> minutes
    clean_strava_data['total_time_min'] = clean_strava_data['total_time_min'] / 60

    # validate: date, time, distance and activity type
    clean_strava_data = clean_strava_data[
        (clean_strava_data['timestamp'] <= now) &
        (clean_strava_data['total_time_min'] > 0) &
        (clean_strava_data['distance_miles'] > 0) &
        (clean_strava_data['activity_type'] == 'Running')
    ]

    expected_cols = ['avg_hr_bpm', 'max_hr_bpm']

    for col in expected_cols:
        if col not in clean_strava_data.columns:
            clean_strava_data[col] = None

    clean_strava_data = clean_strava_data[[
        'activity_id',
        'timestamp', 'total_time_min', 'distance_miles',
        'activity_type', 'avg_hr_bpm', 'max_hr_bpm', 'source'
    ]]

    # standardized distance units: meters -> miles
    clean_strava_data['distance_miles'] = clean_strava_data['distance_miles'] / 1609.34

    strava_raw = strava_raw.astype(str)

    return strava_raw, clean_strava_data, current_prs_df

def write_strava_data(strava_raw, clean_strava_data, conn):
    if MODE == "full_reload":
        clean_strava_data.to_sql("clean_strava_data", conn, if_exists="replace", index=False)
        strava_raw.to_sql("strava_raw", conn, if_exists="replace", index=False)
    else:  # incremental
        clean_strava_data.to_sql("clean_strava_data", conn, if_exists="append", index=False)
        strava_raw.to_sql("strava_raw", conn, if_exists="append", index=False)
        clean_strava_data = clean_strava_data.drop_duplicates(subset=["activity_id"])
        existing_ids = pd.read_sql("SELECT activity_id FROM clean_strava_data", conn)
        clean_strava_data = clean_strava_data[
            ~clean_strava_data["activity_id"].isin(existing_ids["activity_id"])
        ]
        clean_strava_data.to_csv(
            PROJECT_ROOT / "data" / "processed" / "clean_strava_data.csv",
            index=False,)

def write_strava_personal_records(processed_activity_detail_ids_df, current_prs_df, processed_activities_df, conn):
    if len(current_prs_df) > 0:
        current_prs_df = current_prs_df[[
        'id', 'name', 'elapsed_time', 'distance' 
        ]]
        current_prs_df["elapsed_time_minutes"] = current_prs_df["elapsed_time"] / 60
        current_prs_df["distance_miles"] = current_prs_df["distance"] / 1609.34
        current_prs_df["pace"] = current_prs_df["elapsed_time_minutes"] / current_prs_df["distance_miles"]
    else:
        print("current_prs_df is empty!")
        current_prs_df = pd.DataFrame(columns=[
            'id', 'name', 'elapsed_time', 'distance',
            'elapsed_time_minutes', 'distance_miles', 'pace'
        ])
    if MODE == "full_reload":
        processed_activity_detail_ids_df.to_sql("processed_activity_detail_ids", conn, if_exists="replace", index=False)
        current_prs_df.to_sql("current_prs_raw", conn, if_exists="replace",index=False)
        processed_activities_df.to_sql("processed_activities", conn, if_exists="replace", index=False)
    else:
        if not current_prs_df.empty:
            current_prs_df.to_sql("current_prs_raw", conn, if_exists="append", index=False)

t0 = time.time()
access_token = get_access_token()
t1 = time.time()
activities, activity_details_list, current_prs_df, missing, unexpected, processed_activities_df, processed_activity_detail_ids_df = get_activities(access_token, after_timestamp, conn)

if missing:
    print(f"=====================\n WARNING: Incoming data from the activity details endpoint is missing expected columns: \n ===================== \n{sorted(missing)}")
if unexpected:
    print(f"=====================\n INFO: Ignoring unexpected columns in incoming data from the activity details endpoint: \n ===================== \n columns: {sorted(unexpected)}")

print(f"Auth: {time.time() - t0}")
print(f"Strava API: {time.time() - t1} seconds")
now = pd.Timestamp.now()
print("TOTAL ACTIVITIES:", len(activities))

# check if there are any activities to process
processed_activity_ids = set(processed_activities_df["id"])
processed_detail_ids = set(processed_activity_detail_ids_df["id"])

all_details_processed = processed_activity_ids.issubset(processed_detail_ids)
if not activities and all_details_processed:
    print("No new Strava activities. Skipping Strava processing.")
    clean_strava_data = None  # empty placeholder
    strava_raw = None
else:
    t3 = time.time()
    if activities == []:
        print("no activities to process")
        write_strava_personal_records(processed_activity_detail_ids_df, current_prs_df, processed_activities_df, conn)
    else:
        strava_raw, clean_strava_data, current_prs_df = process_strava(activities, current_prs_df)
        print(f"Strava processing: {time.time() - t3} seconds")
        write_strava_data(strava_raw, clean_strava_data, conn)
        write_strava_personal_records(
            processed_activity_detail_ids_df,
            current_prs_df,
            processed_activities_df,
            conn
        )

input_dir = str(PROJECT_ROOT / "data" / "raw" / "tcx")

t4 = time.time()
nike_raw = process_tcx_files(input_dir, conn)
print(f"TCX processing: {time.time() - t4:.2f} seconds")

if nike_raw.empty:
    print("Nike data is empty. Skipping Nike cleaning and storage.")
else:
    # standardized nike run club data
    clean_nike_data = nike_raw.copy().rename(columns={
        'start_time_utc':'timestamp',
        'avg_cadence_rpm':'average_cadence',
        'sport':'activity_type',
        'distance_m':'distance_miles',
        'total_time_s':'total_time_min'
        })
    clean_nike_data['timestamp'] = pd.to_datetime(
        clean_nike_data['timestamp']
    )
    clean_nike_data['source'] = 'Nike'

    # converted timestamp column from: timezone-aware -> timezone-native
    clean_nike_data['timestamp'] = (
        pd.to_datetime(clean_nike_data['timestamp'], utc=True)
          .dt.tz_convert('America/Los_Angeles')
          .dt.tz_localize(None)
    )

    # separated start date and time
    clean_nike_data['start_date'] = clean_nike_data['timestamp'].dt.date
    clean_nike_data['start_time'] = clean_nike_data['timestamp'].dt.time

    # standardized distance units: meters -> miles
    clean_nike_data['distance_miles'] = clean_nike_data['distance_miles'] / 1609.34

    # standardized time units: seconds -> minutes
    clean_nike_data['total_time_min'] = clean_nike_data['total_time_min'] / 60

    # validated nike run club data
    clean_nike_data = clean_nike_data[
        (clean_nike_data['timestamp'] <= now) &
        (clean_nike_data['total_time_min'] > 0) &
        (clean_nike_data['distance_miles'] > 0) &
        (clean_nike_data['activity_type'] == 'Running')
    ]

    # standardize timestamp entry format
    clean_nike_data['timestamp'] = clean_nike_data['timestamp'].dt.strftime("%Y-%m-%d %H:%M:%S")

    clean_nike_data = clean_nike_data.drop_duplicates(subset=['file_path'])

    nike_write_mode = "replace" if NIKE_MODE == "full_reload" else "append"
    nike_raw.to_sql('nike_raw', conn, if_exists=nike_write_mode, index=False)
    clean_nike_data.to_sql(
        'clean_nike_data', conn, if_exists=nike_write_mode, index=False
    )

nike_clean_table_exists = conn.execute(
    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='clean_nike_data'"
).fetchone()
nike_union = """
    UNION ALL
    SELECT
        activity_id,
        timestamp,
        distance_miles,
        total_time_min,
        activity_type,
        total_time_min/distance_miles AS pace,
        source
    FROM clean_nike_data
""" if nike_clean_table_exists else ""

combined_datasets = pd.read_sql(f"""
    SELECT
        activity_id, 
        timestamp, 
        distance_miles, 
        total_time_min, 
        activity_type, 
        total_time_min/distance_miles AS pace, 
        source
    FROM clean_strava_data
    {nike_union}
""", conn)


combined_datasets["timestamp"] = pd.to_datetime(combined_datasets["timestamp"])
combined_datasets['timestamp'] = combined_datasets['timestamp'].dt.tz_localize(None)
print(combined_datasets.head(10))
print(combined_datasets.dtypes)

def dedupe_logic(combined_datasets):
    uid_map = {}  # activity_id -> uid
    uid = 0

    for primary_activity in combined_datasets.itertuples(index=False):
        primary_activity_id = primary_activity.activity_id
        for comparison_activity in combined_datasets.itertuples(index=False):
            primary_source = primary_activity.source
            comparison_source = comparison_activity.source
            comparison_activity_id = comparison_activity.activity_id

            if primary_source == comparison_source:
                continue

            else:
                primary_distance = primary_activity.distance_miles
                comparison_distance = comparison_activity.distance_miles
                primary_elapsed_time = primary_activity.total_time_min
                comparison_elapsed_time = comparison_activity.total_time_min
                primary_timestamp = primary_activity.timestamp
                comparison_timestamp = comparison_activity.timestamp

                distance_threshold = abs(primary_distance - comparison_distance)
                elapsed_time_threshold = abs(primary_elapsed_time - comparison_elapsed_time)
                timestamp_threshold = abs(primary_timestamp - comparison_timestamp)
                timestamp_threshold_seconds = abs(timestamp_threshold.total_seconds())


                if distance_threshold <= 0.1 and elapsed_time_threshold <= 2.0 and timestamp_threshold_seconds <= 60:
                    primary_uid = primary_activity.uid
                    comparison_uid = comparison_activity.uid
                    # primary activity HAS a uid
                    if pd.notna(primary_uid):     
                        # primary activity HAS a uid AND comparison activity HAS a uid
                        if pd.notna(comparison_uid):
                            # primary activity HAS a uid AND comparison ativity has a uid AND primary_uid == comparison_uid 
                            if primary_uid == comparison_uid:
                                continue
                            # primary activity uid DOES NOT equal the comparison activity uid
                            else:
                                print("ERROR: THESE ACTIVITIES SHOULD HAVE THE SAME UID!\n These activities match up in all threshold values but do not have the same uid ")
                                continue
                        # primary activity HAS a uid AND the comparison activity DOES NOT have a uid
                        else:
                            uid_map[comparison_activity_id] = uid                          
                            continue
                    #primary activity DOES NOT have a uid                    
                    else:
                        # primary activity DOES NOT have a uid AND comparison activity HAS a uid
                        if pd.notna(comparison_uid):
                            uid_map[comparison_activity_id] = uid
                            continue
                        # primary activity DOES NOT have a uid AND comparison activity DOES NOT have a uid
                        else:
                            uid_map[primary_activity_id] = uid
                            uid_map[comparison_activity_id] = uid
                            uid += 1                          
                            continue
                else:
                    continue
    combined_datasets["uid"] = combined_datasets["activity_id"].map(uid_map)

    next_uid = max(uid_map.values()) + 1
    for activity in combined_datasets.itertuples(index=False):
        activity_id = activity.activity_id
        if pd.isna(activity.uid):   
            uid_map[activity_id] = next_uid
            next_uid += 1

    combined_datasets["uid"] = combined_datasets["activity_id"].map(uid_map)
    print("CROSS-SOURCE DUPLICATE ACTIVITIES IDENTIFIED")
    return combined_datasets

combined_datasets["uid"] = pd.Series(pd.NA, index=combined_datasets.index, dtype="Int64")
combined_datasets = dedupe_logic(combined_datasets)
combined_datasets.to_sql('combined_datasets', conn, if_exists='replace', index=False)

combined_datasets_final = pd.read_sql("""
    SELECT 
        timestamp, 
        distance_miles, 
        total_time_min, 
        activity_type, 
        pace, 
        source, 
        row_number,
        distance_bucket
    FROM ( 
        SELECT
            timestamp, 
            distance_miles, 
            total_time_min, 
            activity_type, 
            total_time_min/distance_miles AS pace, 
            source,
        CASE 
            WHEN 0 <= distance_miles AND distance_miles < 3 THEN '0-3'
            WHEN 3 <= distance_miles AND distance_miles < 6 THEN '3-6'
            WHEN 6 <= distance_miles AND distance_miles < 10 THEN '6-10'
            ELSE '10+'
        END AS distance_bucket,
            ROW_NUMBER() OVER(
                PARTITION BY(uid) 
                ORDER BY CASE 
                    WHEN source = 'Strava' THEN 0
                    ELSE 1
                END 
                ) AS row_number
            FROM combined_datasets 
        )
    WHERE row_number = 1
""", conn)

# convert timestamp datatype to datetime and go from timezone native -> aware
combined_datasets_final['timestamp'] = pd.to_datetime(combined_datasets_final['timestamp'])
combined_datasets_final['timestamp'] = combined_datasets_final['timestamp'].dt.tz_localize(None)

# assigned week number to run entries
combined_datasets_final['week'] = pd.to_datetime(combined_datasets_final['timestamp']).dt.isocalendar().week
combined_datasets_final['week'] = combined_datasets_final['week'].astype(int)
combined_datasets_final['month'] = pd.to_datetime(combined_datasets_final['timestamp']).dt.month.astype(int)
combined_datasets_final['year'] = pd.to_datetime(combined_datasets_final['timestamp']).dt.year
combined_datasets_final['year'] = combined_datasets_final['year'].astype(int)
combined_datasets_final.to_sql('combined_datasets_final', conn, if_exists='replace', index=False)
combined_datasets_final.to_csv(
    PROJECT_ROOT / "data" / "processed" / "combined_datasets_final.csv",
    index=False,
)

dashboard_overview = pd.read_sql("""
    SELECT 
        COUNT(activity_type) AS total_runs, 
        SUM(distance_miles) AS total_distance_miles, 
        SUM(total_time_min) AS total_duration_min,
        AVG(pace) AS average_pace, 
        MIN(pace) AS fastest_pace, 
        MAX(pace) AS slowest_pace,
        MIN(timestamp) AS first_run_date,
        MAX(timestamp) AS last_run_date
    FROM combined_datasets_final
""", conn)
dashboard_overview.to_sql('dashboard_overview', conn, if_exists='replace', index=False)

source_main = pd.read_sql("""
    SELECT 
        source, 
        row_number
    FROM (
        SELECT 
        timestamp, 
        distance_miles, 
        total_time_min, 
        activity_type,
        total_time_min/distance_miles AS pace,
        source,
        ROW_NUMBER() OVER(
            PARTITION BY(timestamp) 
            ) AS row_number
        FROM combined_datasets 
        )
""", conn)
source_main.to_sql('source_main', conn, if_exists='replace', index=False)

# source comparison table with cte implementation
source_comparison_table = pd.read_sql("""
    WITH 
    mismatched_metrics AS (
        SELECT
            timestamp,
            MAX(CASE WHEN source = 'Strava' THEN distance_miles END) AS strava_distance,
            MAX(CASE WHEN source = 'Nike' THEN distance_miles END) AS nike_distance,
            MAX(CASE WHEN source = 'Strava' THEN total_time_min END) AS strava_duration,
            MAX(CASE WHEN source = 'Nike' THEN total_time_min END) AS nike_duration
        FROM combined_datasets
        GROUP BY timestamp
    ),
    total_and_dupes AS (
        SELECT 
            SUM(CASE WHEN source = 'Nike' THEN 1 ELSE 0 END) AS total_runs_nike,
            SUM(CASE WHEN source = 'Strava' THEN 1 ELSE 0 END) AS total_runs_strava,
            SUM(CASE WHEN row_number > 1 THEN 1 ELSE 0 END) AS duplicate_runs
        FROM source_main
    ),
    raw_source_comparison_table AS (
        SELECT
            *,
            (CASE WHEN strava_distance != nike_distance THEN 'yes' ELSE 'no' END) AS mismatched_distance,
            (CASE WHEN strava_duration != nike_duration THEN 'yes' ELSE 'no' END) AS mismatched_duration
        FROM mismatched_metrics
        CROSS JOIN total_and_dupes 
    )
    SELECT 
        total_runs_nike, 
        total_runs_strava, 
        duplicate_runs, 
        COUNT(mismatched_distance) FILTER (WHERE mismatched_distance = 'yes') AS total_mismatched_distance, 
        COUNT(mismatched_duration) FILTER (WHERE mismatched_duration = 'yes') AS total_mismatched_duration
    FROM raw_source_comparison_table
""", conn)
source_comparison_table.to_sql('source_comparison_table', conn, if_exists='replace', index=False)

performance_analysis = pd.read_sql("""
    SELECT
        distance_bucket,  
        AVG(pace) AS average_pace, 
        MIN(pace) AS fastest_pace, 
        MAX(pace) AS slowest_pace, 
        COUNT(timestamp) AS run_amount
    FROM combined_datasets_final
    GROUP BY distance_bucket
""", conn)
performance_analysis.to_sql('performance_analysis', conn, if_exists='replace',index=False)

end_time = time.time()
print(f"Total runtime: {end_time - start_time:.2f} seconds")

# # testing dynamic query, hardcode for now, later it will take user input 
first_timestamp = '2026-01-01 00:48:51'
last_timestamp = "2026-05-10 16:00:52"

# group by week, month or year
time_frame = "weekly"

# validation for groupings
allowed_groupings = {
    "weekly": "year, week",
    "monthly": "year, month",
    "yearly": "year"
}
grouping_sql = allowed_groupings[time_frame]

dynamic_query = pd.read_sql(f"""
    SELECT 
        year, 
        CASE strftime('%m', timestamp)
            WHEN '01' THEN 'January'
            WHEN '02' THEN 'February'
            WHEN '03' THEN 'March'
            WHEN '04' THEN 'April'
            WHEN '05' THEN 'May'
            WHEN '06' THEN 'June'
            WHEN '07' THEN 'July'
            WHEN '08' THEN 'August'
            WHEN '09' THEN 'September'
            WHEN '10' THEN 'October'
            WHEN '11' THEN 'November'
            WHEN '12' THEN 'December'
        END AS month_name,
        week, 
        COUNT(activity_type) AS total_runs, 
        SUM(distance_miles) AS total_distance, 
        AVG(pace) AS average_pace
    FROM combined_datasets_final
    WHERE timestamp >= ? AND timestamp <= ?
    GROUP BY {grouping_sql}
    ORDER BY {grouping_sql}
""", conn, params=(first_timestamp, last_timestamp))
dynamic_query.to_sql('dynamic_query', conn, if_exists='replace',index=False)

current_prs_raw = pd.read_sql("""
    SELECT * 
    FROM current_prs_raw 
""", conn)

# current_prs table transformations will be here for now
current_prs_clean = current_prs_raw.copy()
current_prs_clean["total_time_min"] = current_prs_clean["elapsed_time"] / 60
current_prs_clean["distance_miles"] = current_prs_clean["distance"] / 1609.34
current_prs_clean["pace"] = current_prs_clean["total_time_min"] / current_prs_clean["distance_miles"]

current_prs_clean.to_sql("current_prs_clean", conn, if_exists='replace', index=False)

current_prs_clean = pd.read_sql("""
    SELECT
        name,
        elapsed_time,
        pace
    FROM (
        SELECT 
            name, 
            elapsed_time, 
            distance,
            pace,
        ROW_NUMBER() OVER(
            PARTITION BY(distance)
            ORDER BY elapsed_time ASC
            ) AS distance_count
        FROM current_prs_clean
        )
    WHERE distance_count = 1
""", conn)
current_prs_clean.to_sql("current_prs_clean", conn, if_exists='replace', index=False)

print(current_prs_raw[["name","elapsed_time","pace"]].head(5))

conn.commit()
conn.close()