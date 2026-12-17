import os
import sqlite3
import uuid
from datetime import datetime, timezone

import folium
import pandas as pd
import streamlit as st
from streamlit_folium import st_folium

st.set_page_config(page_title="Anganwadi Early-Risk MVP", layout="wide")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(BASE_DIR, "data", "worker_queue_latest.parquet")
DB_PATH = os.path.join(BASE_DIR, "data", "anganwadi_outbox.sqlite")


# ==========================================
# 1. SQLITE OUTBOX & OPTIONAL NEON SYNC
# ==========================================
def init_sqlite(db_path: str = DB_PATH) -> None:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS visit_outbox (
            visit_uuid TEXT PRIMARY KEY,
            child_id TEXT NOT NULL,
            month TEXT NOT NULL,
            awc_id TEXT NOT NULL,
            action_code TEXT NOT NULL,
            top_shap_driver TEXT NOT NULL,
            visited_at_utc TEXT NOT NULL,
            synced_to_neon INTEGER NOT NULL DEFAULT 0,
            synced_at_utc TEXT
        )
        """
    )
    conn.commit()
    conn.close()


def record_home_visit(row: pd.Series, db_path: str = DB_PATH) -> str:
    visit_uuid = str(uuid.uuid4())
    now_utc = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO visit_outbox (
            visit_uuid, child_id, month, awc_id, action_code,
            top_shap_driver, visited_at_utc, synced_to_neon, synced_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, 0, NULL)
        """,
        (
            visit_uuid,
            str(row["child_id"]),
            str(row["month"]),
            str(row["awc_id"]),
            str(row.get("action_code", "GENERAL_CHECK")),
            str(row.get("top_shap_driver", "UNKNOWN")),
            now_utc,
        ),
    )
    conn.commit()
    conn.close()
    return visit_uuid


def load_outbox(db_path: str = DB_PATH) -> pd.DataFrame:
    conn = sqlite3.connect(db_path)
    df_out = pd.read_sql_query(
        "SELECT * FROM visit_outbox ORDER BY visited_at_utc DESC",
        conn,
    )
    conn.close()
    return df_out


def sync_outbox_to_neon(db_path: str = DB_PATH) -> tuple[int, str]:
    neon_url = os.getenv("NEON_DATABASE_URL", "").strip()
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    pending_rows = cur.execute(
        """
        SELECT visit_uuid, child_id, month, awc_id, action_code, top_shap_driver, visited_at_utc
        FROM visit_outbox
        WHERE synced_to_neon = 0
        """
    ).fetchall()

    if not pending_rows:
        conn.close()
        return 0, "Koi pending record sync ke liye baaki nahi hai."

    now_utc = datetime.now(timezone.utc).isoformat()

    if neon_url:
        try:
            import psycopg2

            pg_conn = psycopg2.connect(neon_url)
            pg_cur = pg_conn.cursor()
            pg_cur.execute(
                """
                CREATE TABLE IF NOT EXISTS home_visits (
                    visit_uuid TEXT PRIMARY KEY,
                    child_id TEXT NOT NULL,
                    month TEXT NOT NULL,
                    awc_id TEXT NOT NULL,
                    action_code TEXT NOT NULL,
                    top_shap_driver TEXT NOT NULL,
                    visited_at_utc TEXT NOT NULL,
                    synced_at_utc TEXT NOT NULL
                )
                """
            )
            for r in pending_rows:
                pg_cur.execute(
                    """
                    INSERT INTO home_visits (
                        visit_uuid, child_id, month, awc_id, action_code,
                        top_shap_driver, visited_at_utc, synced_at_utc
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (visit_uuid) DO NOTHING
                    """,
                    (*r, now_utc),
                )
            pg_conn.commit()
            pg_cur.close()
            pg_conn.close()
            mode_msg = "Neon PostgreSQL se sync poora hua."
        except Exception as exc:
            conn.close()
            return 0, f"Neon sync error: {exc}"
    else:
        mode_msg = "NEON_DATABASE_URL set nahi hai; local outbox ko synced mark kiya gaya."

    uuids = [(now_utc, r[0]) for r in pending_rows]
    cur.executemany(
        "UPDATE visit_outbox SET synced_to_neon = 1, synced_at_utc = ? WHERE visit_uuid = ?",
        uuids,
    )
    conn.commit()
    conn.close()
    return len(pending_rows), mode_msg


# ==========================================
# 2. HINDI ACTION FALLBACK MAP (FOR ANY DRIVER)
# ==========================================
DRIVER_FALLBACK_HINDI = {
    "TYPO_GATE": (
        "REMEASURE_CHILD",
        "डेटा में माप या एंट्री की त्रुटि संभावित है। बच्चे का वजन और लंबाई दोबारा मापें।",
    ),
    "WHZ": (
        "NUTRITION_COUNSELING",
        "बच्चे का वजन लंबाई के अनुपात में कम है। तुरंत पोषण परामर्श और अतिरिक्त आहार दें।",
    ),
    "peer_whz_mod_z": (
        "PEER_RISK_CHECK",
        "केंद्र/क्षेत्र के अन्य बच्चों की तुलना में पोषण स्थिति कमजोर है। घर जाकर आहार की जांच करें।",
    ),
    "WAZ": (
        "WEIGHT_FOLLOWUP",
        "बच्चे का वजन उम्र के हिसाब से कम है। नियमित वजन जांच और पोषण सलाह दें।",
    ),
    "HAZ": (
        "CHRONIC_GROWTH_CHECK",
        "लंबाई में कमी का संकेत है। दीर्घकालिक पोषण और स्वास्थ्य जांच सुनिश्चित करें।",
    ),
    "age_months": (
        "AGE_SPECIFIC_FEEDING",
        "बच्चे की उम्र के अनुसार पूरक आहार और पोषण अंतराल की जांच करें।",
    ),
    "weight_velocity_kg": (
        "GROWTH_VELOCITY_ALERT",
        "पिछले महीने वजन बढ़ने की गति धीमी रही है। साप्ताहिक वजन निगरानी करें।",
    ),
    "height_velocity_cm": (
        "HEIGHT_VELOCITY_CHECK",
        "पिछले महीने लंबाई बढ़ने की गति कम रही है। पोषण और स्वास्थ्य जांच करें।",
    ),
    "ewma_combined_miss": (
        "HOME_VISIT_ATTENDANCE_THR",
        "उपस्थिति या राशन (THR) में लगातार अंतर दिख रहा है। गृह भेंट कर परिवार से संपर्क करें।",
    ),
    "ewma_att_miss": (
        "ATTENDANCE_FOLLOWUP",
        "आंगनवाड़ी में उपस्थिति लगातार कम है। परिवार को नियमित केंद्र आने के लिए प्रेरित करें।",
    ),
    "thr_packets_received": (
        "THR_DELIVERY_CHECK",
        "टेक-होम राशन (THR) वितरण कम या बाकी है। राशन उपलब्धता और वितरण जांचें।",
    ),
    "diarrhea_recent": (
        "ILLNESS_ORS_ZINC",
        "हाल ही में बीमारी/दस्त की स्थिति रही है। ORS, जिंक और स्वास्थ्य केंद्र रेफरल जांचें।",
    ),
    "maternal_anemia": (
        "MATERNAL_NUTRITION_CHECK",
        "माता के पोषण/एनीमिया से जुड़ा जोखिम है। माता को पोषण और स्वास्थ्य परामर्श दें।",
    ),
    "low_income_flag": (
        "HOUSEHOLD_SUPPORT_CHECK",
        "परिवार की आर्थिक स्थिति संवेदनशील है। नियमित फॉलो-अप और पोषण सहायता प्राथमिकता दें।",
    ),
}


def resolve_task_and_code(row: pd.Series) -> tuple[str, str]:
    driver = str(row.get("top_shap_driver", ""))
    code = str(row.get("action_code", "")).strip()
    task = str(row.get("hindi_task", "")).strip()

    if (not code or code == "GENERAL_CHECK" or not task) and driver in DRIVER_FALLBACK_HINDI:
        return DRIVER_FALLBACK_HINDI[driver]
    if not code:
        code = "GENERAL_CHECK"
    if not task:
        task = "नियमित स्वास्थ्य और पोषण जांच कर गृह भेंट दर्ज करें।"
    return code, task


# ==========================================
# 3. LOAD DATA & INIT DB
# ==========================================
init_sqlite()

if not os.path.exists(DATA_PATH):
    st.error("`data/worker_queue_latest.parquet` nahi mili. Pehle pipeline run karein.")
    st.stop()

queue_df = pd.read_parquet(DATA_PATH)
outbox_df = load_outbox()
completed_children = set(outbox_df["child_id"].tolist()) if not outbox_df.empty else set()

# ==========================================
# 4. SIDEBAR NAVIGATION
# ==========================================
st.sidebar.title("Anganwadi Early-Risk MVP")
selected_view = st.sidebar.radio(
    "View chunein:",
    ["View A: Worker Queue", "View B: Supervisor Pareto & Map"],
)

# ==========================================
# 5. VIEW A: WORKER QUEUE
# ==========================================
if selected_view == "View A: Worker Queue":
    st.title("View A: Anganwadi Worker Task Queue")
    st.caption("30-day SAM/MAM risk + Typo Gate (re-measure & provisional flag) + SHAP Hindi tasks")

    awc_list = sorted(queue_df["awc_id"].dropna().unique().tolist())
    chosen_awc = st.selectbox("Anganwadi Center (AWC) chunein:", awc_list)
    only_actionable = st.checkbox("Sirf High / Medium Priority ya Typo Suspect dikhayein", value=True)

    w_df = queue_df[queue_df["awc_id"] == chosen_awc].copy()
    if only_actionable:
        w_df = w_df[(w_df["priority"].isin(["High", "Medium"])) | (w_df["typo_suspect"] == 1)]

    w_df = w_df.sort_values(by=["final_risk_score", "typo_suspect"], ascending=[False, False]).reset_index(drop=True)

    m1, m2, m3 = st.columns(3)
    m1.metric("Queue Count", len(w_df))
    m2.metric("Typo / Re-measure Cases", int(w_df["typo_suspect"].sum()))
    m3.metric("Visits Logged (This AWC)", int(w_df["child_id"].isin(completed_children).sum()))

    st.divider()

    if w_df.empty:
        st.info("Is filter ke hisaab se is center mein koi pending/actionable row nahi hai.")
    else:
        for pos, row in w_df.iterrows():
            cid = str(row["child_id"])
            mth = str(row["month"])
            is_done = cid in completed_children
            act_code, hindi_msg = resolve_task_and_code(row)
            badge = "DONE" if is_done else f"{row['priority']} ({float(row['final_risk_score']):.2f})"

            with st.container(border=True):
                c1, c2, c3 = st.columns([2.3, 4.7, 2.0])
                with c1:
                    st.markdown(f"**Child:** `{cid}`")
                    st.write(f"Month: `{mth}` | Age: `{row['age_months']}m`")
                    st.write(f"Weight: `{row['weight_kg']} kg` | Height: `{row['height_cm']} cm`")
                    st.write(f"Status: **{badge}**")
                with c2:
                    st.markdown("**Hindi Action Task:**")
                    st.info(hindi_msg)
                    st.caption(
                        f"Driver: `{row['top_shap_driver']}` | Action: `{act_code}` | "
                        f"Provisional Flag: `{int(row['provisional_flag'])}`"
                    )
                with c3:
                    btn_key = f"btn_visit_{chosen_awc}_{cid}_{mth}_{pos}"
                    if not is_done:
                        if st.button("Home Visit Done", key=btn_key):
                            v_id = record_home_visit(row)
                            st.success(f"Outbox saved (UUID: `{v_id[:8]}...`)")
                            st.rerun()
                    else:
                        st.button("Visit Logged", disabled=True, key=f"done_{btn_key}")

    st.divider()
    st.subheader("SQLite Outbox & Sync Status")
    col_sync1, col_sync2 = st.columns([1, 4])
    with col_sync1:
        if st.button("Sync Outbox", key="btn_sync_outbox"):
            synced_cnt, msg = sync_outbox_to_neon()
            st.toast(f"{synced_cnt} records: {msg}")
            st.rerun()
    with col_sync2:
        pending_cnt = int((outbox_df["synced_to_neon"] == 0).sum()) if not outbox_df.empty else 0
        st.write(f"Total outbox rows: **{len(outbox_df)}** | Pending sync: **{pending_cnt}**")

    if not outbox_df.empty:
        st.dataframe(outbox_df, use_container_width=True)

# ==========================================
# 6. VIEW B: SUPERVISOR PARETO + FOLIUM MAP
# ==========================================
else:
    st.title("View B: Supervisor Pareto, Hotspot Map & Briefing")

    high_df = queue_df[queue_df["priority"] == "High"].copy()
    visited_high = int(high_df["child_id"].isin(completed_children).sum())
    pending_high = max(0, len(high_df) - visited_high)

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("High-Risk Children", len(high_df))
    k2.metric("Typo Suspects (All)", int(queue_df["typo_suspect"].sum()))
    k3.metric("High-Risk Visited", visited_high)
    k4.metric("Pending High-Risk Visits", pending_high)

    st.subheader("Supervisor Briefing")
    if not high_df.empty:
        top_awc_series = high_df.groupby(["awc_id", "village"]).size().sort_values(ascending=False)
        top_awc_id, top_village = top_awc_series.index[0]
        top_awc_cnt = int(top_awc_series.iloc[0])
        top_driver_name = str(high_df["top_shap_driver"].mode()[0])
        st.write(
            f"- **Sabse zyada high-risk cases:** `{top_awc_id}` ({top_village}) mein **{top_awc_cnt}** bacche.\n"
            f"- **Mukhya risk driver:** `{top_driver_name}`.\n"
            f"- **Staff focus:** Pehle un centers par jaayein jahan high-risk cases aur pending visits sabse zyada hain."
        )
    else:
        st.write("- Abhi koi High-Risk baccha flagged nahi hai.")

    st.divider()
    left_col, right_col = st.columns(2)

    with left_col:
        st.subheader("80/20 Pareto: High-Risk by Center")
        if not high_df.empty:
            pareto = (
                high_df.groupby(["awc_id", "village"], as_index=False)
                .agg(high_risk_count=("child_id", "count"))
                .sort_values(by="high_risk_count", ascending=False)
                .reset_index(drop=True)
            )
            total_hr = pareto["high_risk_count"].sum()
            pareto["share_pct"] = (pareto["high_risk_count"] / total_hr * 100).round(1)
            pareto["cumulative_pct"] = (pareto["high_risk_count"].cumsum() / total_hr * 100).round(1)

            st.bar_chart(pareto.set_index("awc_id")["high_risk_count"])
            st.dataframe(pareto, use_container_width=True)
        else:
            st.info("Pareto dikhane ke liye High-Risk rows zaroori hain.")

    with right_col:
        st.subheader("Folium Hotspot Map")
        map_source = high_df if not high_df.empty else queue_df.head(20)
        center_lat = float(map_source["lat"].mean())
        center_lon = float(map_source["lon"].mean())

        fmap = folium.Map(location=[center_lat, center_lon], zoom_start=12)
        for _, r in map_source.iterrows():
            is_typo = int(r["typo_suspect"]) == 1
            is_visited = r["child_id"] in completed_children
            marker_color = "green" if is_visited else ("orange" if is_typo else "red")

            folium.CircleMarker(
                location=[float(r["lat"]), float(r["lon"])],
                radius=7,
                color=marker_color,
                fill=True,
                fill_color=marker_color,
                fill_opacity=0.8,
                popup=(
                    f"Child: {r['child_id']}<br>"
                    f"AWC: {r['awc_id']} ({r['village']})<br>"
                    f"Risk: {float(r['final_risk_score']):.2f}<br>"
                    f"Driver: {r['top_shap_driver']}<br>"
                    f"Visited: {'Yes' if is_visited else 'No'}"
                ),
            ).add_to(fmap)

        st_folium(fmap, width=600, height=420)