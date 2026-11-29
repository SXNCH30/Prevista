
import sys
import threading
import time
import json
from pathlib import Path
from datetime import datetime

import uvicorn
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd

from fastapi import FastAPI
from fastapi.responses import FileResponse
from confluent_kafka import Consumer


# ---------------- PROJECT PATH ----------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


# ---------------- STREAMLIT CONFIG ----------------

st.set_page_config(
    page_title="PREVISTA | Command Centre",
    page_icon="◆",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ---------------- THEME ----------------

GOLD = "#D6A85F"
BG = "#111827"
PANEL = "#1B2638"
WHITE = "#F4F0E8"
MUTED = "#A2A9B5"
RED = "#D96B68"
AMBER = "#D6A85F"
GREEN = "#83A58B"


st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Playfair+Display:wght@600;700&display=swap');

:root { color-scheme: dark; }

html, body, [class*="css"] {
    font-family: 'DM Sans', sans-serif;
}

.stApp {
    background: #111827;
    color: #F4F0E8;
}

header[data-testid="stHeader"] {
    background: #111827;
}

.block-container {
    max-width: 1500px;
    padding-top: 2.1rem;
    padding-bottom: 3rem;
}

[data-testid="stSidebar"] {
    background: #151F30;
    border-right: 1px solid #354052;
}

[data-testid="stSidebar"] * {
    color: #F4F0E8;
}

h1, h2, h3 {
    color: #F4F0E8;
    font-weight: 600;
}

h1 {
    font-family: 'Playfair Display', serif;
    letter-spacing: -.5px;
}

p, label, .stCaption {
    color: #A2A9B5;
}

div[data-testid="stMetric"] {
    background: #1B2638;
    border: 1px solid #354052;
    border-radius: 12px;
    padding: 20px;
}

div[data-testid="stMetricLabel"] {
    color: #A2A9B5;
}

div[data-testid="stMetricValue"] {
    color: #D6A85F;
}

.stButton > button {
    background: #D6A85F;
    color: #111827;
    border: 1px solid #D6A85F;
    border-radius: 6px;
    font-weight: 700;
    min-height: 42px;
}

.stButton > button:hover {
    background: #E8C58B;
    border-color: #E8C58B;
    color: #111827;
}

.stButton > button[kind="secondary"] {
    background: #1B2638;
    color: #F4F0E8;
    border: 1px solid #465268;
}

.stButton > button[kind="secondary"]:hover {
    border-color: #D6A85F;
    color: #D6A85F;
}

input, textarea, [data-baseweb="select"] > div {
    background: #1B2638 !important;
    color: #F4F0E8 !important;
}

hr {
    border-color: #354052;
}

[data-testid="stPlotlyChart"] {
    background: #1B2638;
    border: 1px solid #354052;
    border-radius: 12px;
    padding: 8px;
}

[data-testid="stDataFrame"] {
    border: 1px solid #354052;
    border-radius: 10px;
}

.gold-label {
    color: #D6A85F;
    text-transform: uppercase;
    letter-spacing: 3px;
    font-size: 10px;
    font-weight: 700;
}

.hero-card {
    background: linear-gradient(120deg,#202D40,#182233);
    border: 1px solid #465268;
    border-radius: 14px;
    padding: 28px;
}

.event-card {
    background: #1B2638;
    border: 1px solid #354052;
    border-radius: 10px;
    padding: 17px;
    margin-bottom: 10px;
}

div[data-testid="stAlert"] {
    border-radius: 8px;
}
</style>
""", unsafe_allow_html=True)


# ---------------- SESSION STATE ----------------

if "page" not in st.session_state:
    st.session_state.page = "Overview"

if "events" not in st.session_state:
    st.session_state.events = []

if "kafka_connected" not in st.session_state:
    st.session_state.kafka_connected = False


# ---------------- KAFKA CONFIG ----------------

def get_kafka_config(group_id, offset="latest"):
    from config import (
        KAFKA_BOOTSTRAP_SERVERS,
        KAFKA_SECURITY_PROTOCOL,
        KAFKA_SASL_MECHANISM,
        KAFKA_USERNAME,
        KAFKA_PASSWORD
    )

    return {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "security.protocol": KAFKA_SECURITY_PROTOCOL,
        "sasl.mechanism": KAFKA_SASL_MECHANISM,
        "sasl.username": KAFKA_USERNAME,
        "sasl.password": KAFKA_PASSWORD,
        "group.id": group_id,
        "auto.offset.reset": offset,
        "enable.auto.commit": True
    }


# ---------------- MANUAL KAFKA FETCH ----------------

def fetch_kafka_events():
    consumer = None

    try:
        from config import RISK_TOPIC

        consumer = Consumer(
            get_kafka_config(
                "dorara_prevista_dashboard",
                "latest"
            )
        )

        consumer.subscribe([RISK_TOPIC])

        received = []

        for _ in range(12):
            msg = consumer.poll(0.25)

            if msg is None:
                continue

            if msg.error():
                continue

            try:
                event = json.loads(
                    msg.value().decode("utf-8")
                )

                received.append(event)

            except (ValueError, UnicodeDecodeError):
                continue

        st.session_state.kafka_connected = True

        if received:
            st.session_state.events.extend(received)

            # Keep only the latest 200 records
            st.session_state.events = (
                st.session_state.events[-200:]
            )

        return True, len(received)

    except Exception as exc:
        st.session_state.kafka_connected = False
        return False, str(exc)

    finally:
        if consumer is not None:
            consumer.close()


# ---------------- DEMO DATA ----------------

DEMO = [
    {
        "vehicle_id": "vehicle_001",
        "risk_score": 95,
        "risk_level": "HIGH",
        "reasons": [
            "Driver drowsiness",
            "Phone usage",
            "High speed",
            "Pedestrian detected ahead"
        ]
    },
    {
        "vehicle_id": "vehicle_002",
        "risk_score": 65,
        "risk_level": "HIGH",
        "reasons": [
            "Phone usage",
            "Harsh braking"
        ]
    },
    {
        "vehicle_id": "vehicle_003",
        "risk_score": 42,
        "risk_level": "MEDIUM",
        "reasons": [
            "High speed",
            "Sudden acceleration"
        ]
    },
    {
        "vehicle_id": "vehicle_004",
        "risk_score": 18,
        "risk_level": "LOW",
        "reasons": []
    }
]

events = st.session_state.events or DEMO


# ---------------- HELPERS ----------------

def color_for(level):
    return {
        "HIGH": RED,
        "MEDIUM": AMBER,
        "LOW": GREEN
    }.get(level, MUTED)


def gauge(score):
    score = max(0, min(100, score))

    color = (
        RED if score >= 60
        else AMBER if score >= 30
        else GREEN
    )

    fig = go.Figure(go.Indicator(
        mode="gauge+number",
        value=score,
        number={
            "suffix": "/100",
            "font": {
                "size": 38,
                "color": WHITE
            }
        },
        gauge={
            "axis": {
                "range": [0, 100],
                "tickcolor": MUTED
            },
            "bar": {"color": color},
            "bgcolor": PANEL,
            "borderwidth": 0,
            "steps": [
                {"range": [0, 30], "color": "#263B35"},
                {"range": [30, 60], "color": "#423829"},
                {"range": [60, 100], "color": "#482D35"}
            ]
        }
    ))

    fig.update_layout(
        height=270,
        margin=dict(l=20, r=20, t=30, b=10),
        paper_bgcolor=PANEL,
        font_color=WHITE
    )

    return fig


def heading(kicker, title, description):
    st.markdown(f"""
    <div class="gold-label">{kicker}</div>
    <h1 style="font-size:38px;margin:8px 0;">{title}</h1>
    <p>{description}</p>
    """, unsafe_allow_html=True)


def show_event(event):
    level = event.get("risk_level", "UNKNOWN")
    score = event.get("risk_score", 0)
    reasons = event.get("reasons", [])

    if not isinstance(reasons, list):
        reasons = [str(reasons)]

    st.markdown(f"""
    <div class="event-card"
         style="border-left:4px solid {color_for(level)}">

        <div style="display:flex;justify-content:space-between;gap:10px;">
            <b>{event.get('vehicle_id','Unknown vehicle')}</b>
            <b style="color:{color_for(level)}">
                {level} · {score}/100
            </b>
        </div>

        <p style="margin:9px 0 0;">
            {', '.join(map(str, reasons)) if reasons else 'No contributing factors reported'}
        </p>
    </div>
    """, unsafe_allow_html=True)


# ---------------- SIDEBAR ----------------

with st.sidebar:

    st.markdown(
        "<div style='font-size:25px;font-weight:800;letter-spacing:3px;color:#D6A85F'>PREVISTA<span style='color:#F4F0E8'>.</span></div>",
        unsafe_allow_html=True
    )

    st.caption("PREDICTIVE DRIVER SAFETY INTELLIGENCE")
    st.divider()

    st.markdown("**COMMAND CENTRE**")

    pages = [
        "Overview",
        "Live Monitoring",
        "Driver Intelligence",
        "Vehicle Intelligence",
        "Road Intelligence",
        "Risk Analytics",
        "Alerts",
        "About PREVISTA"
    ]

    for item in pages:

        if st.button(
            item,
            key="nav_" + item,
            use_container_width=True,
            type=(
                "primary"
                if st.session_state.page == item
                else "secondary"
            )
        ):
            st.session_state.page = item
            st.rerun()

    st.divider()

    st.caption("DATA CONNECTION")

    if st.session_state.kafka_connected:
        st.success("Kafka connected")
    else:
        st.warning("Kafka fetch not yet confirmed")

    st.caption("PREVISTA · PROTOTYPE 01")


# ---------------- PAGE HEADER ----------------

page = st.session_state.page

st.markdown(f"""
<div style="display:flex;justify-content:space-between;align-items:center;gap:15px;flex-wrap:wrap;">

    <div>
        <div class="gold-label">PREVISTA / COMMAND CENTRE</div>
        <h1 style="font-size:35px;margin:7px 0;">{page}</h1>
    </div>

    <div style="text-align:right;">
        <div style="color:#D6A85F;font-size:11px;letter-spacing:2px;">
            SYSTEM STATUS
        </div>

        <div style="font-size:13px;">
            ● Monitoring interface ready
        </div>

        <div style="font-size:11px;color:#A2A9B5;">
            {datetime.now().strftime("%d %b %Y · %H:%M:%S")}
        </div>
    </div>

</div>
""", unsafe_allow_html=True)

st.divider()

left, right = st.columns([1, 3])

with left:

    if st.button(
        "↻ Fetch Kafka data",
        use_container_width=True
    ):

        success, result = fetch_kafka_events()

        if success:
            st.success(
                f"{result} new event(s) received."
            )
        else:
            st.error(
                "Kafka fetch failed. Check connection and credentials."
            )

        st.rerun()

with right:

    st.caption(
        "Showing fetched Kafka assessments when available; "
        "otherwise using clearly illustrative demo records."
    )


events = st.session_state.events or DEMO


# ---------------- OVERVIEW ----------------

if page == "Overview":

    heading(
        "FLEET INTELLIGENCE",
        "A clearer view of driving risk.",
        "A unified assessment of driver behaviour, vehicle telemetry and road context."
    )

    high = sum(
        e.get("risk_level") == "HIGH"
        for e in events
    )

    medium = sum(
        e.get("risk_level") == "MEDIUM"
        for e in events
    )

    low = sum(
        e.get("risk_level") == "LOW"
        for e in events
    )

    average = round(
        sum(e.get("risk_score", 0) for e in events)
        / max(len(events), 1)
    )

    a, b, c, d = st.columns(4)

    a.metric("ASSESSMENTS", len(events))
    b.metric("HIGH RISK", high)
    c.metric("MEDIUM RISK", medium)
    d.metric("LOW RISK", low)

    st.markdown("### Risk overview")

    a, b = st.columns([1, 1.5])

    with a:

        st.markdown("**FLEET RISK INDEX**")

        st.plotly_chart(
            gauge(average),
            use_container_width=True
        )

    with b:

        st.markdown("**RISK DISTRIBUTION**")

        df = pd.DataFrame({
            "Risk level": ["HIGH", "MEDIUM", "LOW"],
            "Assessments": [high, medium, low]
        })

        fig = px.bar(
            df,
            x="Risk level",
            y="Assessments",
            color="Risk level",
            color_discrete_map={
                "HIGH": RED,
                "MEDIUM": AMBER,
                "LOW": GREEN
            }
        )

        fig.update_layout(
            paper_bgcolor=PANEL,
            plot_bgcolor=PANEL,
            font_color=WHITE,
            showlegend=False,
            margin=dict(l=15, r=15, t=20, b=15)
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    st.markdown("### Recent assessments")

    for event in events[:5]:
        show_event(event)


# ---------------- LIVE MONITORING ----------------

elif page == "Live Monitoring":

    heading(
        "MONITORING",
        "Vehicle status and risk.",
        "Inspect the latest risk assessment available for each vehicle."
    )

    vehicles = sorted(
        set(
            e.get("vehicle_id", "Unknown")
            for e in events
        )
    )

    selected = st.selectbox(
        "Select vehicle",
        vehicles
    )

    event = next(
        e for e in events
        if e.get("vehicle_id") == selected
    )

    a, b = st.columns([1, 1.5])

    with a:

        st.markdown("**CURRENT RISK INDEX**")

        st.plotly_chart(
            gauge(event.get("risk_score", 0)),
            use_container_width=True
        )

    with b:

        level = event.get("risk_level", "UNKNOWN")

        st.markdown(
            f"<h2 style='color:{color_for(level)}'>{level} RISK</h2>",
            unsafe_allow_html=True
        )

        st.metric("Vehicle ID", selected)

        st.metric(
            "Risk score",
            f"{event.get('risk_score', 0)}/100"
        )

        st.markdown("**CONTRIBUTING FACTORS**")

        reasons = event.get("reasons", [])

        if isinstance(reasons, list):
            for reason in reasons:
                st.warning(reason)
        else:
            st.warning(str(reasons))

        if not reasons:
            st.success("No contributing factors reported.")

    st.info(
        "This page displays the latest records fetched from Kafka. "
        "Automatic Streamlit refresh is not enabled."
    )


# ---------------- DRIVER INTELLIGENCE ----------------

elif page == "Driver Intelligence":

    heading(
        "INTELLIGENCE LAYER 01",
        "The driver behind the wheel.",
        "Assess behavioural signals that may contribute to unsafe driving."
    )

    a, b, c = st.columns(3)

    a.metric("DROWSINESS", "Signal")
    b.metric("PHONE USAGE", "Signal")
    c.metric("DISTRACTION", "Signal")

    st.markdown("### Driver event simulation")

    drowsy = st.checkbox("Drowsiness detected")
    phone = st.checkbox("Phone usage detected")
    distraction = st.checkbox("Driver distraction detected")

    if st.button("Assess driver risk"):

        score = (
            35 * drowsy
            + 25 * phone
            + 15 * distraction
        )

        st.plotly_chart(
            gauge(score),
            use_container_width=True
        )

        if score >= 60:
            st.error(f"HIGH DRIVER RISK · {score}/100")

        elif score >= 30:
            st.warning(f"MEDIUM DRIVER RISK · {score}/100")

        else:
            st.success(f"LOW DRIVER RISK · {score}/100")


# ---------------- VEHICLE INTELLIGENCE ----------------

elif page == "Vehicle Intelligence":

    heading(
        "INTELLIGENCE LAYER 02",
        "Vehicle telemetry.",
        "Analyse speed, acceleration and braking behaviour."
    )

    speed = st.slider(
        "Vehicle speed (km/h)",
        0, 140, 60
    )

    acceleration = st.slider(
        "Acceleration (m/s²)",
        0.0, 6.0, 1.0, 0.5
    )

    braking = st.checkbox("Harsh braking detected")

    if st.button("Assess vehicle risk"):

        score = 0
        reasons = []

        if speed > 80:
            score += 20
            reasons.append("High speed")

        if acceleration > 3:
            score += 15
            reasons.append("Sudden acceleration")

        if braking:
            score += 20
            reasons.append("Harsh braking")

        st.plotly_chart(
            gauge(score),
            use_container_width=True
        )

        for reason in reasons:
            st.warning(reason)

        if not reasons:
            st.success(
                "No configured vehicle risk factors detected."
            )


# ---------------- ROAD INTELLIGENCE ----------------

elif page == "Road Intelligence":

    heading(
        "INTELLIGENCE LAYER 03",
        "The road around the vehicle.",
        "Assess nearby road users and environmental hazards."
    )

    pedestrian = st.checkbox(
        "Pedestrian detected ahead"
    )

    traffic = st.selectbox(
        "Traffic conditions",
        ["Clear", "Busy", "Heavy"]
    )

    hazard = st.checkbox(
        "Road hazard detected"
    )

    if st.button("Assess road risk"):

        score = (
            15 * pedestrian
            + 10 * (traffic == "Busy")
            + 20 * (traffic == "Heavy")
            + 25 * hazard
        )

        st.plotly_chart(
            gauge(score),
            use_container_width=True
        )

        if pedestrian:
            st.warning("Pedestrian detected")

        if traffic != "Clear":
            st.warning(f"{traffic} traffic")

        if hazard:
            st.warning("Road hazard detected")

        if score == 0:
            st.success(
                "No configured road risk factors detected."
            )


# ---------------- RISK ANALYTICS ----------------

elif page == "Risk Analytics":

    heading(
        "SAFETY ANALYTICS",
        "Patterns across assessments.",
        "Explore the risk scores and classifications in the available records."
    )

    df = pd.DataFrame(events)

    if not df.empty:

        df["risk_score"] = pd.to_numeric(
            df["risk_score"],
            errors="coerce"
        ).fillna(0)

        a, b = st.columns(2)

        with a:

            st.markdown("**RISK SCORE BY VEHICLE**")

            fig = px.bar(
                df,
                x="vehicle_id",
                y="risk_score",
                color="risk_level",
                color_discrete_map={
                    "HIGH": RED,
                    "MEDIUM": AMBER,
                    "LOW": GREEN
                }
            )

            fig.update_layout(
                paper_bgcolor=PANEL,
                plot_bgcolor=PANEL,
                font_color=WHITE
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

        with b:

            st.markdown("**RISK CLASSIFICATION**")

            counts = (
                df["risk_level"]
                .value_counts()
                .reset_index()
            )

            counts.columns = ["Risk level", "Count"]

            fig = px.pie(
                counts,
                names="Risk level",
                values="Count",
                hole=0.65,
                color="Risk level",
                color_discrete_map={
                    "HIGH": RED,
                    "MEDIUM": AMBER,
                    "LOW": GREEN
                }
            )

            fig.update_layout(
                paper_bgcolor=PANEL,
                font_color=WHITE
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

        st.markdown("### Assessment records")

        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True
        )

    else:
        st.info("No assessments available.")


# ---------------- ALERTS ----------------

elif page == "Alerts":

    heading(
        "EVENT CENTRE",
        "Safety alerts.",
        "Review and filter risk assessment events."
    )

    level_filter = st.selectbox(
        "Filter",
        ["ALL", "HIGH", "MEDIUM", "LOW"]
    )

    filtered = [
        e for e in events
        if (
            level_filter == "ALL"
            or e.get("risk_level") == level_filter
        )
    ]

    for event in filtered:
        show_event(event)

    if not filtered:
        st.info("No matching events.")


# ---------------- ABOUT PREVISTA ----------------

elif page == "About PREVISTA":

    heading(
        "THE PLATFORM",
        "Predictive Driver Safety Intelligence.",
        "PREVISTA brings multiple safety signals together to form a contextual view of driving risk."
    )

    st.markdown("""
    <div class="hero-card">

        <div class="gold-label">OUR PRINCIPLE</div>

        <h2 style="font-family:'Playfair Display';font-size:34px;">
            Risk is rarely just one signal.
        </h2>

        <p>
            A distracted driver, elevated speed and a pedestrian ahead
            can create a more concerning situation together than any
            one signal considered in isolation.
        </p>

    </div>
    """, unsafe_allow_html=True)

    st.markdown("### Three intelligence layers")

    a, b, c = st.columns(3)

    a.markdown("#### DRIVER")
    a.write("Drowsiness, phone usage and attention.")

    b.markdown("#### VEHICLE")
    b.write("Speed, acceleration and braking.")

    c.markdown("#### ROAD")
    c.write("Pedestrians, traffic and hazards.")

    st.markdown("### Technology")

    st.write(
        "Python · Apache Kafka · Condense · OpenCV · "
        "Computer Vision · Streamlit · Plotly"
    )

    st.markdown("### Method")

    st.write(
        "Events are streamed through Kafka, combined by the risk engine "
        "and published as risk assessments for dashboard consumption. "
        "The current weighted scoring model is a prototype, not a "
        "validated crash probability or guaranteed crash prediction."
    )


# ---------------- FOOTER ----------------

st.divider()

st.markdown(
    "<div style='text-align:center;color:#A2A9B5;font-size:11px;letter-spacing:2px;'>PREVISTA · MIDNIGHT GOLD EDITION</div>",
    unsafe_allow_html=True
)


# ============================================================
# PREVISTA WEBSITE API + BACKGROUND KAFKA LISTENER
# ============================================================

api = FastAPI(title="PREVISTA Live Risk API")

# Latest risk assessment for every vehicle
latest_risks = {}

# Thread-safe shared storage
risk_lock = threading.Lock()


# ---------------- WEBSITE KAFKA LISTENER ----------------

def kafka_background_listener():

    consumer = None

    try:

        from config import RISK_TOPIC

        print("PREVISTA: Connecting website to Kafka...")

        consumer = Consumer(
            get_kafka_config(
                "dorara_prevista_web_dashboard_v2",
                "earliest"
            )
        )

        consumer.subscribe([RISK_TOPIC])

        print(
            f"PREVISTA: Listening to Kafka topic: {RISK_TOPIC}"
        )

        while True:

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                print(
                    "PREVISTA Kafka error:",
                    message.error()
                )
                continue

            try:

                event = json.loads(
                    message.value().decode("utf-8")
                )

                vehicle_id = event.get("vehicle_id")

                if not vehicle_id:
                    print(
                        "PREVISTA: Received event without vehicle_id"
                    )
                    continue

                with risk_lock:

                    latest_risks[vehicle_id] = event

                print(
                    f"PREVISTA RECEIVED: {vehicle_id} | "
                    f"Risk: {event.get('risk_score')} | "
                    f"Level: {event.get('risk_level')}"
                )

            except (ValueError, UnicodeDecodeError) as error:

                print(
                    "PREVISTA: Invalid Kafka message:",
                    error
                )

    except Exception as error:

        print(
            "PREVISTA WEBSITE KAFKA CONNECTION FAILED:",
            repr(error)
        )

    finally:

        if consumer is not None:
            consumer.close()

        print("PREVISTA: Website Kafka listener stopped.")


# ---------------- WEBSITE ROUTES ----------------

@api.get("/")
def serve_website():

    website_file = Path(__file__).with_name("index.html")

    if not website_file.exists():
        return {
            "error": "index.html not found",
            "expected_location": str(website_file)
        }

    return FileResponse(website_file)


@api.get("/api/risks")
def get_risks():

    with risk_lock:
        return list(latest_risks.values())


@api.get("/api/health")
def api_health():

    with risk_lock:

        return {
            "status": "online",
            "vehicles": len(latest_risks),
            "kafka_listener": "running"
        }


# ---------------- API STARTUP ----------------

@api.on_event("startup")
def start_kafka_listener():

    listener = threading.Thread(
        target=kafka_background_listener,
        daemon=True,
        name="PREVISTA-Kafka-Website-Listener"
    )

    listener.start()

    print("PREVISTA: Website API startup complete.")


# ---------------- START API ONCE ----------------

@st.cache_resource
def start_website_api():

    server_config = uvicorn.Config(
        api,
        host="127.0.0.1",
        port=8000,
        log_level="warning"
    )

    server = uvicorn.Server(server_config)

    server_thread = threading.Thread(
        target=server.run,
        daemon=True,
        name="PREVISTA-Website-API"
    )

    server_thread.start()

    time.sleep(1)

    print("PREVISTA: Website API started at http://127.0.0.1:8000")

    return server_thread


# Launch the API once, even when Streamlit reruns
start_website_api()
