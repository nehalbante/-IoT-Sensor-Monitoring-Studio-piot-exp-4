import json
import queue
import time
import uuid
from datetime import datetime

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st
import paho.mqtt.client as mqtt

st.markdown("""
    <style>
        [data-testid="stAppViewContainer"] {
            background-color: #FFFDF7;
        }

        [data-testid="stHeader"] {
            background-color: #FFFDF7;
        }

        [data-testid="stSidebar"] {
            background-color: #F8F5EC;
        }
    </style>
""", unsafe_allow_html=True)

st.set_page_config(page_title="IoT Sensor Lab | Experiment 4", page_icon="🌡️", layout="wide")

st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Patrick+Hand&family=Nunito:wght@400;600;700;800&display=swap');
html, body, [class*="css"] {font-family:'Nunito',sans-serif;color:#273746;}
.stApp {background:radial-gradient(circle at 10% 10%,#fff0d9 0,transparent 25%),radial-gradient(circle at 90% 15%,#e5f3eb 0,transparent 25%),#fffdf8;}
h1,h2,h3 {font-family:'Patrick Hand',cursive!important;color:#263746!important;}
.hero {border:2px solid #354b5e;border-radius:18px 13px 20px 14px;padding:20px 24px;background:#fffaf0;box-shadow:5px 5px 0 #d9cdb8;margin-bottom:18px;}
.hero small {color:#687784;letter-spacing:1px;font-weight:800;}
.hero h1 {font-size:2.5rem;margin:4px 0;}
.hero p {margin:0;color:#53616d;}
.card {background:white;border:1.7px solid #526779;border-radius:15px 11px 17px 12px;padding:14px 16px;box-shadow:3px 3px 0 #e6ddce;margin-bottom:12px;}
div[data-testid="stMetric"] {background:white;border:1.5px solid #758696;border-radius:13px;padding:10px 13px;box-shadow:2px 2px 0 #e8dfd1;}
.stButton>button {border:1.7px solid #334b60;border-radius:11px 8px 12px 9px;background:#f5e7c8;color:#263746;font-weight:800;box-shadow:2px 2px 0 #d8c6a5;}
.stButton>button:hover {background:#f1dba9;color:#263746;border-color:#263746;}
hr {border-top:1px dashed #b8b2a8;}
</style>
<div class="hero">
<small>PRINCIPLES OF IoT · EXPERIMENT 4</small>
<h1>🌡️ IoT Sensor Monitoring Studio</h1>
<p>Analyze temperature readings, detect threshold violations, and communicate through MQTT.</p>
</div>
""", unsafe_allow_html=True)

if "data" not in st.session_state: st.session_state.data = None
if "events" not in st.session_state: st.session_state.events = queue.Queue()
if "received" not in st.session_state: st.session_state.received = []
if "sub_client" not in st.session_state: st.session_state.sub_client = None
if "sub_active" not in st.session_state: st.session_state.sub_active = False
if "suffix" not in st.session_state: st.session_state.suffix = uuid.uuid4().hex[:8]
if "mqtt_status" not in st.session_state: st.session_state.mqtt_status = "Not connected"

def make_data(n=50, seed=42):
    rng = np.random.default_rng(seed)
    ts = pd.date_range(start=pd.Timestamp.now().floor("5min")-pd.Timedelta(minutes=5*(n-1)), periods=n, freq="5min")
    vals = rng.normal(28, 4, n)
    for i, v in [(10,36),(20,38),(35,40)]:
        if i < n: vals[i] = v
    return pd.DataFrame({"Timestamp":ts, "Temperature":np.round(vals,2)})

def on_connect(client, userdata, flags, reason_code, properties):
    ok = getattr(reason_code, "value", reason_code) == 0
    userdata.put({"type":"status","text":"Connected to MQTT broker" if ok else f"Connection failed: {reason_code}"})
    if ok: client.subscribe(userdata_topic(client), qos=0)

def userdata_topic(client):
    return getattr(client, "_exp4_topic", "")

def on_message(client, userdata, msg):
    try: payload = msg.payload.decode("utf-8")
    except Exception: payload = repr(msg.payload)
    userdata.put({"type":"message","time":datetime.now().strftime("%H:%M:%S"),"topic":msg.topic,"payload":payload})

def drain_events():
    while True:
        try: event = st.session_state.events.get_nowait()
        except queue.Empty: break
        if event["type"] == "status":
            st.session_state.mqtt_status = event["text"]
        else:
            st.session_state.received.append(event)
            st.session_state.received = st.session_state.received[-300:]

def stop_subscriber():
    c = st.session_state.sub_client
    if c:
        try: c.loop_stop(); c.disconnect()
        except Exception: pass
    st.session_state.sub_client = None
    st.session_state.sub_active = False
    st.session_state.mqtt_status = "Disconnected"

drain_events()
page = st.sidebar.radio("Workspace", ["Sensor Analysis","MQTT Communication","About Experiment"])
st.sidebar.caption("Light sketch theme · Public MQTT test broker")

if page == "Sensor Analysis":
    st.subheader("📈 Temperature analysis")
    c1,c2 = st.columns(2)
    with c1:
        st.markdown('<div class="card">',unsafe_allow_html=True)
        st.markdown("#### Generate simulated readings")
        n = st.slider("Number of readings",10,200,50,5)
        seed = st.number_input("Random seed",0,99999,42)
        if st.button("Generate sensor dataset",use_container_width=True):
            st.session_state.data = make_data(n,int(seed))
            st.success(f"Generated {n} readings.")
        st.markdown('</div>',unsafe_allow_html=True)
    with c2:
        st.markdown('<div class="card">',unsafe_allow_html=True)
        st.markdown("#### Upload an existing CSV")
        up = st.file_uploader("CSV needs Timestamp and Temperature columns",type=["csv"])
        if up is not None:
            try:
                d = pd.read_csv(up)
                if not {"Timestamp","Temperature"}.issubset(d.columns):
                    st.error("Required columns: Timestamp, Temperature")
                else:
                    d["Timestamp"] = pd.to_datetime(d["Timestamp"],errors="coerce")
                    d["Temperature"] = pd.to_numeric(d["Temperature"],errors="coerce")
                    d = d.dropna(subset=["Timestamp","Temperature"]).sort_values("Timestamp")
                    st.session_state.data = d.reset_index(drop=True)
                    st.success(f"Loaded {len(d)} readings.")
            except Exception as e: st.error(str(e))
        st.markdown('</div>',unsafe_allow_html=True)

    if st.session_state.data is not None:
        d = st.session_state.data.copy()
        threshold = st.number_input("Temperature threshold (°C)",value=35.0,step=0.5)
        high = d[d["Temperature"] > threshold]
        a,b,c = st.columns(3)
        a.metric("Total readings",len(d))
        b.metric("Above threshold",len(high))
        c.metric("Maximum temperature",f"{d['Temperature'].max():.2f} °C")
        fig = px.line(d,x="Timestamp",y="Temperature",markers=True,title="Temperature variation over time")
        fig.add_hline(y=threshold,line_dash="dash",line_color="#d9534f",annotation_text=f"Threshold {threshold} °C")
        fig.update_layout(paper_bgcolor="#fffdf8",plot_bgcolor="#fffdf8",font_color="#34495e")
        st.plotly_chart(fig,use_container_width=True)
        st.markdown("#### Readings above threshold")
        st.dataframe(high,use_container_width=True)
        st.markdown("#### Sensor dataset")
        st.dataframe(d,use_container_width=True)
        st.download_button("Download temperature_readings.csv",d.to_csv(index=False).encode(), "temperature_readings.csv","text/csv")
    else:
        st.info("Generate readings or upload your existing CSV to begin.")

elif page == "MQTT Communication":
    st.subheader("📡 MQTT publisher and subscriber")
    broker = st.text_input("Broker", "broker.emqx.io")
    port = st.number_input("Port",1,65535,1883)
    topic = st.text_input("Topic",f"mtech_iot/experiment4/{st.session_state.suffix}/temperature")
    st.caption("The publisher sends the same readings currently loaded in Sensor Analysis.")
    left,right = st.columns(2)
    with left:
        st.markdown('<div class="card">',unsafe_allow_html=True)
        st.markdown("#### 🟢 Subscriber")
        st.write("Start listening for messages on the selected topic.")
        if not st.session_state.sub_active:
            if st.button("Start subscriber",use_container_width=True):
                try:
                    client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                                         client_id=f"exp4-sub-{st.session_state.suffix}",
                                         userdata=st.session_state.events)
                    client._exp4_topic = topic
                    client.on_connect = on_connect
                    client.on_message = on_message
                    client.connect(broker,int(port),60)
                    client.loop_start()
                    st.session_state.sub_client = client
                    st.session_state.sub_active = True
                    st.session_state.mqtt_status = "Connecting..."
                    st.success("Subscriber started.")
                except Exception as e: st.error(f"Subscriber error: {e}")
        else:
            st.success(st.session_state.mqtt_status)
            if st.button("Stop subscriber",use_container_width=True):
                stop_subscriber()
                st.info("Subscriber stopped.")
        st.markdown('</div>',unsafe_allow_html=True)
    with right:
        st.markdown('<div class="card">',unsafe_allow_html=True)
        st.markdown("#### 🔵 Publisher")
        delay = st.number_input("Delay between messages (seconds)",0.1,5.0,0.5,0.1)
        if st.button("Publish sensor readings",use_container_width=True):
            if st.session_state.data is None:
                st.error("Generate or upload data in Sensor Analysis first.")
            else:
                pub = None
                try:
                    pub = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                                      client_id=f"exp4-pub-{st.session_state.suffix}")
                    pub.connect(broker,int(port),60)
                    pub.loop_start()
                    time.sleep(1)
                    rows = st.session_state.data.copy()
                    progress = st.progress(0)
                    status = st.empty()
                    for i,row in rows.iterrows():
                        payload = {"Sensor_ID":"TEMP001","Timestamp":str(row["Timestamp"]),
                                   "Temperature":round(float(row["Temperature"]),2),"Unit":"C"}
                        info = pub.publish(topic,json.dumps(payload),qos=0)
                        info.wait_for_publish(timeout=5)
                        progress.progress((i+1)/len(rows))
                        status.write(f"Published {i+1} / {len(rows)}")
                        time.sleep(float(delay))
                    st.success(f"Published {len(rows)} readings to {topic}.")
                except Exception as e: st.error(f"Publisher error: {e}")
                finally:
                    if pub:
                        try: pub.loop_stop(); pub.disconnect()
                        except Exception: pass
        st.markdown('</div>',unsafe_allow_html=True)

    st.markdown("---")
    st.markdown("#### 📥 Received MQTT messages")
    drain_events()
    st.write("Subscriber status:",st.session_state.mqtt_status)
    if st.session_state.received:
        st.metric("Messages received",len(st.session_state.received))
        st.dataframe(pd.DataFrame(st.session_state.received),use_container_width=True)
    else:
        st.info("Start the subscriber, then publish the sensor readings.")
    if st.button("Refresh received messages"): st.rerun()
    if st.button("Clear received messages"): 
        st.session_state.received = []
        st.rerun()
    st.caption("Start subscriber first. Publisher and subscriber must use the same topic.")

else:
    st.subheader("About Experiment 4")
    st.markdown("""
    <div class="card">
    <b>Part 1 – Sensor analysis</b><br>
    Generate or load temperature readings, plot their variation over time, and identify values above a selected threshold.
    <hr>
    <b>Part 2 – MQTT communication</b><br>
    Start a subscriber, publish the same dataset, and inspect received sensor messages.
    <hr>
    <b>Workflow</b><br>
    1. Generate or upload readings.<br>
    2. Explore the graph and threshold violations.<br>
    3. Start the MQTT subscriber.<br>
    4. Publish the current dataset.<br>
    5. Review received messages.
    </div>
    """,unsafe_allow_html=True)
    st.warning("The default public broker is for testing only. Use simulated, non-sensitive data.")
