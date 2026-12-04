\# Global Maritime Intelligence \& Port Analytics System



An end-to-end Big Data Analytics platform for analyzing global maritime vessel movements, shipping routes, port activity, and geographic distribution using AIS data and distributed data-processing technologies.



!\[Project](https://img.shields.io/badge/Project-Big%20Data%20Analytics-blue)

!\[Python](https://img.shields.io/badge/Python-3.x-yellow)

!\[Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.x-orange)

!\[MongoDB](https://img.shields.io/badge/MongoDB-Database-green)

!\[Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-red)



\---



\## 1. Project Overview



The Global Maritime Intelligence \& Port Analytics System is designed to process and analyze large-scale Automatic Identification System (AIS) data to generate meaningful insights into worldwide maritime activities.



The platform integrates distributed data processing, data engineering, analytics, database management, and interactive visualization into a unified architecture.



It helps analyze:



\- Global vessel movement patterns.

\- Vessel-level activity and route information.

\- Port activity and traffic distribution.

\- Geographic concentration of maritime observations.

\- Regional and global shipping patterns.

\- Vessel speed and movement characteristics.



The system also incorporates a Kafka-based streaming pipeline to demonstrate the ingestion and processing of AIS messages.



\## 2. Project Objectives



\- Process millions of AIS records efficiently.

\- Build a scalable data-processing pipeline using Apache Spark.

\- Store processed datasets in Parquet format.

\- Analyze vessel movements, shipping routes, and port activity.

\- Integrate Apache Kafka for streaming data ingestion.

\- Store analytical results in MongoDB.

\- Develop interactive dashboards for maritime intelligence.



\## 3. System Architecture



```text

&#x20;            AIS DATA SOURCE

&#x20;                   |

&#x20;                   v

&#x20;         DATA INGESTION LAYER

&#x20;                   |

&#x20;                   v

&#x20;         DATA CLEANING \& VALIDATION

&#x20;                   |

&#x20;                   v

&#x20;            APACHE SPARK

&#x20;                   |

&#x20;                   v

&#x20;         PARQUET DATA STORAGE

&#x20;                   |

&#x20;                   v

&#x20;         ANALYTICS PROCESSING

&#x20;                   |

&#x20;         +---------+----------+

&#x20;         |         |          |

&#x20;         v         v          v

&#x20;      Vessel     Route       Port

&#x20;     Analytics  Analytics  Analytics

&#x20;         |         |          |

&#x20;         +---------+----------+

&#x20;                   |

&#x20;                   v

&#x20;               MONGODB

&#x20;                   |

&#x20;                   v

&#x20;         STREAMLIT DASHBOARD

&#x20;                   |

&#x20;                   v

&#x20;         MARITIME INTELLIGENCE

&#x20;             VISUALIZATION



&#x20;      STREAMING PIPELINE



&#x20;      AIS MESSAGE PRODUCER

&#x20;                   |

&#x20;                   v

&#x20;            APACHE KAFKA

&#x20;                   |

&#x20;                   v

&#x20;           KAFKA CONSUMER

&#x20;                   |

&#x20;                   v

&#x20;               MONGODB

```



\## 4. Technologies Used



| Technology | Purpose |

|---|---|

| Python | Data processing and application development |

| Apache Hadoop HDFS | Distributed file storage |

| Apache Spark | Large-scale data processing |

| Apache Parquet | Columnar data storage |

| Apache Kafka | Streaming message ingestion |

| MongoDB | Analytical data storage |

| Streamlit | Interactive dashboard development |

| Plotly | Data visualization |

| Pandas | Data inspection and preprocessing |



\## 5. Dataset Information



The project uses historical AIS vessel-tracking data and port information.



\### AIS Dataset



\- Source file: `AIS\_2022\_03\_31.csv`

\- Original records: 7,167,046

\- Validated records: 7,166,906

\- Date covered: 31 March 2022

\- Important attributes include:

&#x20; - MMSI

&#x20; - BaseDateTime

&#x20; - LAT

&#x20; - LON

&#x20; - SOG

&#x20; - COG



\### Port Dataset



\- Source file: `Port\_Data.csv`

\- Port records after processing: 480

\- Contains port-related geographic and identification information.



\*\*Note:\*\* The AIS dataset represents historical observations from a single date. It should not be interpreted as a live global vessel-tracking feed.



\## 6. Key Analytics



The platform generates multiple analytical datasets, including:



| Analytical Dataset | Description |

|---|---|

| Geographic Activity | Geographic distribution of AIS observations |

| Vessel Summary | Vessel-level activity statistics |

| Vessel Route Summary | Vessel movement and route information |

| Port Activity Summary | Port-level activity analysis |

| Busiest Ports | Identification of high-activity ports |

| Regional Activity | Maritime activity across geographic regions |

| Country Activity | Country-level maritime activity |

| Speed Distribution | Distribution of vessel speeds |



\## 7. Dashboard Features



The Streamlit dashboard provides an interactive interface for exploring maritime analytics.



\### Dashboard capabilities



\- Global AIS observation density map.

\- Vessel activity analysis.

\- Port activity and comparison.

\- Route and voyage analytics.

\- Regional and country-level insights.

\- Interactive filters.

\- Dark and light display modes.



\### Dashboard Screenshots



The screenshots below demonstrate the project's dashboard interface.



\#### Global Maritime Dashboard



!\[Global Maritime Dashboard](screenshots/Screenshot%202026-11-23%20202244.png)



\#### Maritime Analytics Dashboard



!\[Maritime Analytics](screenshots/Screenshot%202026-11-23%20202301.png)



\#### Geographic and Port Analytics



!\[Geographic and Port Analytics](screenshots/Screenshot%202026-11-23%20202307.png)



\## 8. Project Structure



```text

Maritime-Intelligence/

│

├── dashboard/

│   ├── app.py

│   ├── database.py

│   └── requirements.txt

│

├── reports/

│   ├── dataset\_inspection.txt

│   ├── parquet\_validation.txt

│   ├── port\_analytics\_validation.txt

│   └── route\_analytics\_validation.txt

│

├── screenshots/

│   ├── Screenshot 2026-11-23 202244.png

│   ├── Screenshot 2026-11-23 202301.png

│   └── Screenshot 2026-11-23 202307.png

│

├── src/

│   ├── analytics/

│   ├── database/

│   ├── ingestion/

│   ├── interface/

│   └── processing/

│

├── .streamlit/

│   └── config.toml

│

└── requirements.txt

```



\## 9. Installation and Execution



\### Prerequisites



Install and configure the following:



\- Python

\- Java JDK 17

\- Apache Hadoop

\- Apache Spark

\- Apache Kafka

\- MongoDB



\### Step 1: Clone the repository



```powershell

git clone https://github.com/ashokkn010/Projects-Portfolio.git

```



\### Step 2: Navigate to the project



```powershell

cd Projects-Portfolio\\Big-Data\\Maritime-Intelligence

```



\### Step 3: Create a virtual environment



```powershell

python -m venv venv

```



\### Step 4: Activate the environment



```powershell

.\\venv\\Scripts\\Activate.ps1

```



\### Step 5: Install Python dependencies



```powershell

pip install -r requirements.txt

```



\### Step 6: Start MongoDB



Ensure that the MongoDB service is running and the application can connect to the configured local MongoDB instance.



\### Step 7: Run the dashboard



```powershell

streamlit run dashboard\\app.py

```



Open the dashboard in your browser:



```text

http://localhost:8501

```



\*\*Note:\*\* The project requires the corresponding historical datasets and processed analytics to be available locally. Large raw and processed datasets are excluded from this GitHub repository.



\## 10. Results and Project Highlights



The historical AIS processing workflow produced the following results:



| Metric | Result |

|---|---:|

| Original AIS Records | 7,167,046 |

| Validated AIS Records | 7,166,906 |

| Vessels Identified | 15,831 |

| Ports Processed | 480 |

| Geographic Activity Records | 16,193 |

| Vessel Route Summary Records | 15,831 |

| Port Activity Summary Records | 480 |



These results demonstrate the processing and analytical capabilities of the platform on the selected historical dataset.



\## 11. Future Enhancements



\- Integrate a live AIS data provider or API.

\- Implement real-time vessel tracking.

\- Add automated anomaly detection.

\- Develop predictive vessel arrival-time models.

\- Expand port congestion analysis.

\- Introduce machine learning for maritime pattern recognition.

\- Deploy the dashboard on a cloud platform.



\## 12. Author



\*\*Developed as a Big Data Analytics project.\*\*



\*\*Technologies:\*\* Python | Hadoop | Spark | Kafka | MongoDB | Streamlit | Plotly



\*\*GitHub Repository:\*\*  

https://github.com/ashokkn010/Projects-Portfolio



\---



\*Global Maritime Intelligence \& Port Analytics System — Turning maritime data into actionable insights.\*

