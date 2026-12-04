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
# DASHBOARD APPEARANCE
# --------------------------------------------------

theme_mode = st.sidebar.selectbox(
    "Dashboard Appearance",
    ["Dark Mode", "Light Mode"],
    index=0,
    key="dashboard_theme"
)

is_dark = theme_mode == "Dark Mode"

if is_dark:
    app_bg = "#080D16"
    sidebar_bg = "#101824"
    panel_bg = "#151F2D"
    text_color = "#F5F7FA"
    muted_color = "#B8C5D3"
    accent_color = "#00D9F5"
    border_color = "#293748"
    input_bg = "#182333"
    note_bg = "#122333"
    note_text = "#E5F9FF"
    button_text = "#001018"
    chart_template = "plotly_dark"
    land_color = "#182536"
    ocean_color = "#081321"
    lake_color = "#10243A"
    country_color = "#40536A"
    coast_color = "#6B8299"
    grid_color = "#293C50"
    marker_color = "#B5F5FF"
    colorbar_bg = "#101824"
    chart_font_color = "#E5EDF5"
else:
    app_bg = "#F3F6FA"
    sidebar_bg = "#E7EDF5"
    panel_bg = "#FFFFFF"
    text_color = "#172B45"
    muted_color = "#52657C"
    accent_color = "#1769AA"
    border_color = "#D3DDE8"
    input_bg = "#FFFFFF"
    note_bg = "#E5F1FC"
    note_text = "#173B63"
    button_text = "#FFFFFF"
    chart_template = "plotly_white"
    land_color = "#E6ECF2"
    ocean_color = "#D9EAF7"
    lake_color = "#C9E0F2"
    country_color = "#9AAFC3"
    coast_color = "#718BA5"
    grid_color = "#CBD7E3"
    marker_color = "#174F86"
    colorbar_bg = "#FFFFFF"
    chart_font_color = "#24364B"

px.defaults.template = chart_template

# --------------------------------------------------
# THEME CSS
# --------------------------------------------------

dashboard_css = f"""
<style>
.stApp,
[data-testid="stAppViewContainer"],
[data-testid="stMain"] {{
    background-color: {app_bg} !important;
    color: {text_color} !important;
}}

[data-testid="stHeader"] {{
    background-color: {app_bg} !important;
}}

[data-testid="stSidebar"] {{
    background-color: {sidebar_bg} !important;
    border-right: 1px solid {border_color} !important;
}}

[data-testid="stSidebar"] * {{
    color: {text_color} !important;
}}

.stApp p,
.stApp li,
.stApp label,
.stApp [data-testid="stCaptionContainer"] {{
    color: {text_color};
}}

.main-title,
h1, h2, h3, h4 {{
    color: {accent_color} !important;
}}

.sub-title {{
    color: {muted_color} !important;
}}

.section-title {{
    color: {accent_color} !important;
}}

div[data-testid="stMetric"] {{
    background-color: {panel_bg} !important;
    border: 1px solid {border_color} !important;
    padding: 18px;
    border-radius: 12px;
}}

div[data-testid="stMetricLabel"],
div[data-testid="stMetricLabel"] * {{
    color: {accent_color} !important;
}}

div[data-testid="stMetricValue"],
div[data-testid="stMetricValue"] * {{
    color: {text_color} !important;
    font-weight: 800;
}}

[data-testid="stSelectbox"] div[data-baseweb="select"] > div,
.stTextInput input,
.stTextArea textarea {{
    background-color: {input_bg} !important;
    color: {text_color} !important;
    border-color: {border_color} !important;
}}

[data-testid="stSelectbox"] div[data-baseweb="select"] * {{
    color: {text_color} !important;
}}

.stButton button {{
    background-color: {accent_color} !important;
    color: {button_text} !important;
    border: 1px solid {accent_color} !important;
    border-radius: 8px;
    font-weight: 700;
}}

.stButton button:hover {{
    opacity: 0.85;
}}

.data-note {{
    background-color: {note_bg} !important;
    padding: 12px;
    border: 1px solid {accent_color};
    border-radius: 8px;
    color: {note_text} !important;
}}

hr {{
    border-color: {border_color} !important;
}}

[data-testid="stMetricValue"] {{
    font-size: 1.8rem !important;
    white-space: nowrap !important;
    overflow: visible !important;
    text-overflow: clip !important;
}}

[data-testid="stMetricValue"] > div {{
    font-size: 1.8rem !important;
    white-space: nowrap !important;
    overflow: visible !important;
    text-overflow: clip !important;
}}

</style>
"""

st.markdown(dashboard_css, unsafe_allow_html=True)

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
            template=chart_template,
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
            template=chart_template,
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
        template=chart_template,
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
            template=chart_template,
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


# GLOBAL AIS ACTIVITY MAP - DARK MARITIME THEME
# --------------------------------------------------

st.markdown(
    "<h2 style='color:#00E5FF;'>Global AIS Activity Map</h2>",
    unsafe_allow_html=True
)

st.caption(
    "Explore historical AIS activity across global geographical grid locations. "
    "Marker size and colour represent AIS observation intensity."
)

if not geographic_df.empty:

    map_df = geographic_df.copy()

    # Convert columns to numeric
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

    # Remove invalid coordinates and missing observations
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
        & (map_df["AIS_Observations"] >= 0)
    ]

    if not map_df.empty:

        fig = px.scatter_geo(
            map_df,

            lat="Latitude_Grid",
            lon="Longitude_Grid",

            size="AIS_Observations",
            color="AIS_Observations",

            hover_data={
                "Latitude_Grid": ":.2f",
                "Longitude_Grid": ":.2f",
                "AIS_Observations": ":,",
                "Unique_Vessels": ":,",
                "Average_Speed_Knots": ":.2f"
            },

            color_continuous_scale=[
                [0.00, "#172554"],
                [0.20, "#1D4ED8"],
                [0.40, "#06B6D4"],
                [0.60, "#22D3EE"],
                [0.80, "#F59E0B"],
                [1.00, "#F43F5E"]
            ],

            size_max=23,
            opacity=0.85,

            projection="natural earth"
        )

        # Dark geographic appearance
        fig.update_geos(
            showland=True,
            landcolor=land_color,

            showocean=True,
            oceancolor=ocean_color,

            showlakes=True,
            lakecolor=lake_color,

            showcountries=True,
            countrycolor=country_color,
            countrywidth=0.6,

            showcoastlines=True,
            coastlinecolor=coast_color,
            coastlinewidth=0.7,

            showframe=False,

            lataxis_showgrid=True,
            lataxis_gridcolor=grid_color,
            lataxis_gridwidth=0.5,

            lonaxis_showgrid=True,
            lonaxis_gridcolor=grid_color,
            lonaxis_gridwidth=0.5,

            bgcolor=app_bg
        )

        # Improve marker appearance
        fig.update_traces(
            marker=dict(
                line=dict(
                    width=0.35,
                    color=marker_color
                )
            )
        )

        # Dark dashboard layout
        fig.update_layout(
            template=chart_template,

            title=dict(
                text="GLOBAL MARITIME ACTIVITY DENSITY",
                font=dict(
                    size=18,
                    color=accent_color
                ),
                x=0.02,
                y=0.96
            ),

            paper_bgcolor=app_bg,
            plot_bgcolor=app_bg,

            font=dict(
                family="Arial",
                color=chart_font_color,
                size=12
            ),

            height=720,

            margin=dict(
                l=10,
                r=10,
                t=65,
                b=15
            ),

            coloraxis_colorbar=dict(
                title=dict(
                    text="AIS<br>OBSERVATIONS",
                    font=dict(color=accent_color)
                ),
                tickfont=dict(color=chart_font_color),
                thickness=16,
                len=0.75,
                bgcolor=colorbar_bg,
                outlinecolor=border_color
            )
        )

        # Render interactive map
        st.plotly_chart(
            fig,
            use_container_width=True,
            config={
                "displayModeBar": True,
                "scrollZoom": True,
                "displaylogo": False,
                "responsive": True
            }
        )

        st.caption(
            f"Displaying {len(map_df):,} geographic grid records. "
            "Historical AIS observations from 31 March 2022. "
            "This map does not represent live vessel positions."
        )

    else:
        st.warning("No valid geographic coordinates available.")

else:
    st.warning("No geographic activity data available.")


