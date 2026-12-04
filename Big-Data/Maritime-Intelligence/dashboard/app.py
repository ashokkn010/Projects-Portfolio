import streamlit as st
import pandas as pd
import plotly.express as px

from database import get_database, fetch_collection


# --------------------------------------------------
# PAGE CONFIGURATION
# --------------------------------------------------

st.set_page_config(
    page_title="Global Maritime Intelligence",
    page_icon=":ship:",
    layout="wide",
    initial_sidebar_state="expanded"
)


# --------------------------------------------------
# CUSTOM CSS
# --------------------------------------------------

st.markdown("""
<style>
    .stApp {
        background-color: #f3f6fa;
    }

    .main-title {
        font-size: 32px;
        font-weight: 800;
        color: #12304a;
    }

    .sub-title {
        color: #52677b;
        font-size: 15px;
    }

    div[data-testid="stMetric"] {
        background-color: white;
        border: 1px solid #dce5ee;
        padding: 18px;
        border-radius: 12px;
        box-shadow: 0 2px 6px rgba(0,0,0,0.04);
    }

    .section-title {
        color: #12304a;
        font-size: 21px;
        font-weight: 700;
    }

    .data-note {
        background-color: #e8f1fa;
        padding: 12px;
        border-radius: 8px;
        color: #24445f;
    }
</style>
""", unsafe_allow_html=True)


# --------------------------------------------------
# HEADER
# --------------------------------------------------

st.markdown(
    '<div class="main-title"> Global Maritime Shipping '
    '& Port Intelligence System</div>',
    unsafe_allow_html=True
)

st.markdown(
    '<div class="sub-title">Big Data Analytics | '
    'Vessel Movement | Port Activity | Route Intelligence</div>',
    unsafe_allow_html=True
)

st.write("")

st.markdown("""
<div class="data-note">
<b>Dataset coverage:</b> AIS observations from 31 March 2022.
This dashboard presents historical analytical results, not live
global vessel positions.
</div>
""", unsafe_allow_html=True)

st.write("")


# --------------------------------------------------
# SIDEBAR
# --------------------------------------------------

st.sidebar.title(" Maritime Navigation")
st.sidebar.markdown("---")
st.sidebar.write("**Dashboard:** Global Overview")
st.sidebar.write("**Database:** MongoDB")
st.sidebar.write("**Database name:** maritime_intelligence")
st.sidebar.markdown("---")

if st.sidebar.button(" Refresh Dashboard", width="stretch"):
    st.cache_data.clear()
    st.rerun()


# --------------------------------------------------
# DATABASE CONNECTION
# --------------------------------------------------

@st.cache_resource
def connect_database():
    return get_database()


@st.cache_data(ttl=60)
def load_data(collection_name):
    client, db = connect_database()
    records = fetch_collection(db, collection_name)
    return pd.DataFrame(records)


try:
    client, db = connect_database()
    client.admin.command("ping")

    st.sidebar.success("MongoDB Connected")

    vessel_df = load_data("vessel_summary")
    port_df = load_data("port_activity_summary")
    vessel_type_df = load_data("vessel_type_distribution")
    speed_df = load_data("speed_distribution")
    route_region_df = load_data("route_regional_activity")
    country_df = load_data("country_activity_summary")
    geographic_df = load_data("geographic_activity")

except Exception as error:
    st.sidebar.error("MongoDB Disconnected")
    st.error("Unable to connect to MongoDB.")
    st.code(str(error))
    st.info(
        "Check that the MongoDB Windows service is running "
        "and that the connection string is correct."
    )
    st.stop()


# --------------------------------------------------
# DATA VALIDATION
# --------------------------------------------------

if vessel_df.empty or port_df.empty:
    st.error("Required dashboard collections are empty.")
    st.stop()

# --------------------------------------------------
# INTERACTIVE COUNTRY AND PORT FILTERS
# --------------------------------------------------

st.sidebar.markdown("---")
st.sidebar.subheader(" Explore Port Activity")

country_options = sorted(
    port_df["Country"].dropna().unique().tolist()
)

selected_country = st.sidebar.selectbox(
    "Select Country",
    ["All Countries"] + country_options,
    key="country_filter"
)

# Filter ports according to selected country
if selected_country == "All Countries":
    country_filtered_df = port_df.copy()
else:
    country_filtered_df = port_df[
        port_df["Country"] == selected_country
    ].copy()

port_options = sorted(
    country_filtered_df["Port Name"].dropna().unique().tolist()
)

selected_port = st.sidebar.selectbox(
    "Select Port",
    ["All Ports"] + port_options,
    key="port_filter"
)

# Apply both country and port filters
filtered_port_df = country_filtered_df.copy()

if selected_port != "All Ports":
    filtered_port_df = filtered_port_df[
        filtered_port_df["Port Name"] == selected_port
    ].copy()

st.sidebar.caption(
    f"Matching port records: {len(filtered_port_df):,}"
)



# --------------------------------------------------
# KPI CALCULATIONS
# --------------------------------------------------

total_vessels = len(vessel_df)

total_ports = len(port_df)

total_observations = int(
    pd.to_numeric(
        vessel_df["Total_Observations"],
        errors="coerce"
    ).fillna(0).sum()
)

total_route_segments = 0

if (
    not route_region_df.empty
    and "Route_Segments" in route_region_df.columns
):
    total_route_segments = int(
        pd.to_numeric(
            route_region_df["Route_Segments"],
            errors="coerce"
        ).fillna(0).sum()
    )


# --------------------------------------------------
# KPI CARDS
# --------------------------------------------------

st.markdown(
    '<div class="section-title"> Global Maritime Overview</div>',
    unsafe_allow_html=True
)

st.write("")

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "AIS Observations",
    f"{total_observations:,}"
)

col2.metric(
    "Unique Vessels",
    f"{total_vessels:,}"
)

col3.metric(
    "Ports Analyzed",
    f"{total_ports:,}"
)

col4.metric(
    "Regional Route Segments",
    f"{total_route_segments:,}"
)

st.write("")
st.markdown("---")


# --------------------------------------------------
# VESSEL TYPE DISTRIBUTION
# --------------------------------------------------

st.markdown(
    '<div class="section-title"> Vessel Analytics</div>',
    unsafe_allow_html=True
)

chart1, chart2 = st.columns(2)

with chart1:
    st.subheader("Vessel Type Distribution")

    if not vessel_type_df.empty:
        vessel_chart_data = vessel_type_df.copy()

        vessel_chart_data["Unique_Vessels"] = pd.to_numeric(
            vessel_chart_data["Unique_Vessels"],
            errors="coerce"
        ).fillna(0)

        vessel_chart_data["AIS_Observations"] = pd.to_numeric(
            vessel_chart_data["AIS_Observations"],
            errors="coerce"
        ).fillna(0)

        vessel_chart_data["Vessel_Type_Label"] = (
            "Type " +
            vessel_chart_data["Vessel_Type_Group"]
            .astype(str)
            .str.replace(r"\.0$", "", regex=True)
        )

        vessel_chart_data = (
            vessel_chart_data
            .sort_values("Unique_Vessels", ascending=False)
            .head(15)
            .sort_values("Unique_Vessels", ascending=True)
        )

        fig = px.bar(
            vessel_chart_data,
            x="Unique_Vessels",
            y="Vessel_Type_Label",
            orientation="h",
            text="Unique_Vessels",
            hover_data=["Vessel_Type_Group", "AIS_Observations"],
            labels={
                "Vessel_Type_Label": "Vessel Type",
                "Unique_Vessels": "Unique Vessels",
                "AIS_Observations": "AIS Observations"
            },
            title="Top 15 Vessel Types by Unique Vessels"
        )

        fig.update_traces(
            texttemplate="%{text:,}",
            textposition="outside",
            cliponaxis=False
        )

        fig.update_layout(
            template="plotly_white",
            showlegend=False,
            height=520,
            margin=dict(l=35, r=65, t=65, b=45),
            xaxis_title="Number of Unique Vessels",
            yaxis_title="Vessel Type"
        )

        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No vessel type data available.")

# --------------------------------------------------
# SPEED DISTRIBUTION
# --------------------------------------------------

with chart2:
    st.subheader("Vessel Speed Distribution")

    if not speed_df.empty:
        speed_chart_data = speed_df.copy()

        speed_chart_data["AIS_Observations"] = pd.to_numeric(
            speed_chart_data["AIS_Observations"],
            errors="coerce"
        ).fillna(0)

        speed_chart_data["Unique_Vessels"] = pd.to_numeric(
            speed_chart_data["Unique_Vessels"],
            errors="coerce"
        ).fillna(0)

        speed_chart_data["Average_Speed_Knots"] = pd.to_numeric(
            speed_chart_data["Average_Speed_Knots"],
            errors="coerce"
        ).fillna(0)

        fig = px.pie(
            speed_chart_data,
            names="Speed_Category",
            values="AIS_Observations",
            hole=0.48,
            custom_data=[
                "Unique_Vessels",
                "Average_Speed_Knots"
            ],
            labels={
                "Speed_Category": "Speed Category",
                "AIS_Observations": "AIS Observations",
                "Unique_Vessels": "Unique Vessels",
                "Average_Speed_Knots": "Average Speed (knots)"
            },
            title="AIS Observations by Speed Category"
        )

        fig.update_traces(
            textinfo="percent+value",
            texttemplate="%{percent:.1%}<br>%{value:,.0f}",
            textposition="inside",
            hovertemplate=(
                "<b>%{label}</b><br>"
                "AIS Observations: %{value:,.0f}<br>"
                "Percentage: %{percent:.1%}<br>"
                "Unique Vessels: %{customdata[0]:,.0f}<br>"
                "Average Speed: %{customdata[1]:.2f} knots"
                "<extra></extra>"
            )
        )

        fig.update_layout(
            template="plotly_white",
            height=520,
            margin=dict(l=25, r=25, t=65, b=35),
            legend_title_text="Speed Category"
        )

        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No speed distribution data available.")

st.markdown("---")


# --------------------------------------------------
# BUSIEST PORTS
# --------------------------------------------------

st.markdown(
    '<div class="section-title">Port Activity Analytics</div>',
    unsafe_allow_html=True
)

if not filtered_port_df.empty:
    top_ports = filtered_port_df.copy()

    top_ports["Estimated_Port_Pressure"] = pd.to_numeric(
        top_ports["Estimated_Port_Pressure"],
        errors="coerce"
    ).fillna(0)

    top_ports = (
        top_ports
        .sort_values("Estimated_Port_Pressure", ascending=False)
        .head(10)
        .sort_values("Estimated_Port_Pressure", ascending=True)
    )

    fig = px.bar(
        top_ports,
        x="Estimated_Port_Pressure",
        y="Port Name",
        color="Country",
        orientation="h",
        text="Estimated_Port_Pressure",
        hover_data=[
            "Vessels_In_Port",
            "Recent_Arrivals",
            "Recent_Departures",
            "Expected_Arrivals"
        ],
        title="Top 10 Ports by Estimated Port Pressure",
        labels={
            "Estimated_Port_Pressure": "Estimated Port Pressure",
            "Port Name": "Port",
            "Country": "Country"
        }
    )

    fig.update_traces(
        texttemplate="%{text:,.0f}",
        textposition="outside",
        cliponaxis=False
    )

    fig.update_layout(
        template="plotly_white",
        height=520,
        margin=dict(l=35, r=75, t=65, b=45),
        yaxis_title="Port",
        xaxis_title="Estimated Port Pressure",
        yaxis={"categoryorder": "total ascending"},
        legend_title_text="Country"
    )

    st.plotly_chart(fig, width="stretch")
else:
    st.info("No port activity data available for the selected filters.")

# --------------------------------------------------
# COUNTRY ACTIVITY
# --------------------------------------------------

st.subheader("Country-wise Port Activity")

if not country_df.empty:
    country_chart_data = country_df.copy()

    # Apply the selected country filter only when needed
    if selected_country != "All Countries":
        country_chart_data = country_chart_data[
            country_chart_data["Country"] == selected_country
        ].copy()

    if (
        not country_chart_data.empty
        and "Vessels_In_Port" in country_chart_data.columns
    ):
        country_chart_data["Vessels_In_Port"] = pd.to_numeric(
            country_chart_data["Vessels_In_Port"],
            errors="coerce"
        ).fillna(0)

        country_chart_data = (
            country_chart_data
            .groupby("Country", as_index=False)["Vessels_In_Port"]
            .sum()
            .sort_values("Vessels_In_Port", ascending=False)
            .head(10)
        )

        fig = px.bar(
            country_chart_data,
            x="Country",
            y="Vessels_In_Port",
            title="Top Countries by Vessels in Port",
            color="Vessels_In_Port",
            labels={
                "Country": "Country",
                "Vessels_In_Port": "Vessels in Port"
            },
            hover_data={
                "Vessels_In_Port": ":,.0f"
            }
        )

        fig.update_layout(
            template="plotly_white",
            xaxis_tickangle=-35,
            height=420,
            margin=dict(l=40, r=30, t=65, b=100),
            coloraxis_showscale=False
        )

        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No country activity data available for this selection.")
else:
    st.info("No country activity data available.")

# --------------------------------------------------
# TOP PORTS TABLE
# --------------------------------------------------

st.subheader("Top 10 Port Details")

display_columns = [
    "Country",
    "Port Name",
    "Type",
    "Vessels_In_Port",
    "Recent_Arrivals",
    "Recent_Departures",
    "Expected_Arrivals",
    "Estimated_Port_Pressure"
]

available_columns = [
    col for col in display_columns if col in port_df.columns
]

if not filtered_port_df.empty:
    st.dataframe(
        top_ports[available_columns],
        width="stretch",
        hide_index=True
    )
else:
    st.info("No ports found for the selected filters.")

# --------------------------------------------------
# GLOBAL MARITIME ACTIVITY MAP
# --------------------------------------------------

st.markdown("---")

st.markdown(
    '<div class="section-title"> Global Maritime Activity Map</div>',
    unsafe_allow_html=True
)

# --------------------------------------------------
# FILTERED PORT ACTIVITY SUMMARY
# --------------------------------------------------

st.subheader(" Selected Port Activity Summary")

def safe_sum(dataframe, column):
    if column not in dataframe.columns:
        return 0

    return pd.to_numeric(
        dataframe[column],
        errors="coerce"
    ).fillna(0).sum()


filtered_port_count = len(filtered_port_df)

filtered_vessels = safe_sum(
    filtered_port_df, "Vessels_In_Port"
)

filtered_arrivals = safe_sum(
    filtered_port_df, "Recent_Arrivals"
)

filtered_departures = safe_sum(
    filtered_port_df, "Recent_Departures"
)

filtered_pressure = safe_sum(
    filtered_port_df, "Estimated_Port_Pressure"
)

summary1, summary2, summary3, summary4, summary5 = st.columns(5)

summary1.metric(
    "Matching Ports",
    f"{filtered_port_count:,}"
)

summary2.metric(
    "Vessels in Port",
    f"{filtered_vessels:,.0f}"
)

summary3.metric(
    "Recent Arrivals",
    f"{filtered_arrivals:,.0f}"
)

summary4.metric(
    "Recent Departures",
    f"{filtered_departures:,.0f}"
)

summary5.metric(
    "Estimated Port Pressure",
    f"{filtered_pressure:,.0f}"
)

st.caption(
    "Summary reflects the selected country and port filters. "
    "Estimated Port Pressure is a project-defined indicator."
)

st.markdown("---")


st.write(
    "Explore historical AIS activity across geographical grid locations. "
    "Larger and more intensely colored markers indicate higher AIS activity."
)

if not geographic_df.empty:

    map_df = geographic_df.copy()

    # Convert geographic and analytical columns to numeric
    numeric_columns = [
        "Latitude_Grid",
        "Longitude_Grid",
        "AIS_Observations",
        "Unique_Vessels",
        "Average_Speed_Knots"
    ]

    for column in numeric_columns:
        map_df[column] = pd.to_numeric(
            map_df[column],
            errors="coerce"
        )

    # Remove records with missing or invalid coordinates
    map_df = map_df.dropna(
        subset=[
            "Latitude_Grid",
            "Longitude_Grid",
            "AIS_Observations"
        ]
    )

    map_df = map_df[
        map_df["Latitude_Grid"].between(-90, 90)
        & map_df["Longitude_Grid"].between(-180, 180)
    ]

    if not map_df.empty:

        fig = px.scatter_geo(
            map_df,
            lat="Latitude_Grid",
            lon="Longitude_Grid",
            size="AIS_Observations",
            color="AIS_Observations",
            hover_name="Latitude_Grid",
            hover_data={
                "Latitude_Grid": True,
                "Longitude_Grid": True,
                "AIS_Observations": ":,",
                "Unique_Vessels": ":,",
                "Average_Speed_Knots": ":.2f"
            },
            color_continuous_scale="Turbo",
            size_max=18,
            opacity=0.65,
            projection="natural earth",
            title="Global AIS Observation Density"
        )

        fig.update_geos(
            showland=True,
            landcolor="#e8edf2",
            showocean=True,
            oceancolor="#dceaf5",
            showcountries=True,
            countrycolor="white",
            showcoastlines=True,
            coastlinecolor="#8799aa"
        )

        fig.update_layout(
            template="plotly_white",
            height=650,
            margin=dict(l=10, r=10, t=60, b=10),
            coloraxis_colorbar_title="AIS<br>Observations"
        )

        st.plotly_chart(
            fig,
            width="stretch",
            config={
                "scrollZoom": True,
                "displayModeBar": True,
                "displaylogo": False,
                "responsive": True
            }
        )
   

        st.caption(
            f"Displaying {len(map_df):,} geographic grid records. "
            "These represent historical AIS activity on 31 March 2022, "
            "not live vessel positions."
        )

    else:
        st.warning("No valid geographic coordinates available.")

else:
    st.warning("No geographic activity data available.")


# --------------------------------------------------
# FOOTER
# --------------------------------------------------

st.markdown("---")

st.caption(
    "Global Maritime Shipping and Port Intelligence System | "
    "Built with Python, Streamlit, Plotly, MongoDB, "
    "Apache Kafka, Apache Spark and Hadoop HDFS."
)

st.caption(
    "Note: Estimated Port Pressure is a project-defined "
    "comparative indicator, not an official port congestion measure."
)
