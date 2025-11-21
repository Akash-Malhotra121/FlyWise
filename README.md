# 🚀 Flywise - Intelligent Flight Monitoring System

![Python](https://img.shields.io/badge/Python-3.8%2B-blue)
![Streamlit](https://img.shields.io/badge/Streamlit-1.29-red)
![Airflow](https://img.shields.io/badge/Airflow-2.8-green)
![License](https://img.shields.io/badge/License-MIT-yellow)

An AI-powered flight monitoring and travel assistant system that proactively manages flight disruptions using real-time data and intelligent recommendations.

## ✨ Features

- 🔍 **Real-time Flight Monitoring** - Track flights and detect delays instantly
- 🤖 **AI Travel Assistant** - Chat-based interface for personalized recommendations
- 📊 **Predictive Analytics** - ML models to predict delays before they happen
- 🗺️ **Multi-modal Alternatives** - Suggests flights, driving routes, trains, and hotels
- 📧 **Smart Notifications** - Proactive alerts with actionable alternatives
- 📈 **Analytics Dashboard** - Insights into flight patterns and airline performance

## 🏗️ Architecture

```
┌─────────────────────────────────────────────┐
│           User Interface (Streamlit)         │
├─────────────────────────────────────────────┤
│            AI Agent (LangGraph)              │
├─────────────────────────────────────────────┤
│         Data Pipeline (Airflow)              │
├─────────────────────────────────────────────┤
│      Data Warehouse (Snowflake)              │
│        Bronze → Silver → Gold                │
├─────────────────────────────────────────────┤
│   External APIs (Aviation Edge, Weather)     │
└─────────────────────────────────────────────┘
```

## 🚀 Quick Start

### Prerequisites

- Python 3.8 or higher
- pip package manager
- (Optional) Snowflake account
- (Optional) Aviation Edge API key

### Installation

1. **Clone the repository**
   ```bash
   cd flywise
   ```

2. **Create virtual environment**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install dependencies**
   ```bash
   pip install -r requirements/development.txt
   ```

4. **Configure environment variables**
   ```bash
   cp .env.example .env
   # Edit .env with your credentials
   ```

5. **Run the application**
   ```bash
   streamlit run streamlit/app.py
   ```

6. **Access the dashboard**
   Open http://localhost:8501 in your browser

## 📁 Project Structure

```
flywise/
├── airflow/              # Apache Airflow DAGs and configurations
│   ├── dags/            # DAG definitions
│   └── plugins/         # Custom operators
├── src/                 # Core application code
│   ├── api/            # External API integrations
│   ├── data/           # Database connectors
│   ├── notifications/  # Alert system
│   ├── agent/          # AI agent logic
│   └── analytics/      # ML models
├── streamlit/          # Web application
│   ├── pages/          # App pages
│   └── components/     # Reusable UI components
├── database/           # Database schemas and migrations
├── tests/              # Test suite
└── docker/             # Docker configurations
```

## 🔧 Configuration

### Environment Variables

Key environment variables in `.env`:

```bash
# Snowflake
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=your_account

# APIs
AVIATION_EDGE_API_KEY=your_key

# Email
SMTP_SERVER=smtp.gmail.com
SMTP_USERNAME=your_email@gmail.com
```

### Running with Docker

```bash
docker-compose up -d
```

## 📊 Data Pipeline

The system uses Apache Airflow to orchestrate data pipelines:

1. **Flight Monitoring DAG** - Checks flight status every 15 minutes
2. **Historical Data DAG** - Ingests historical flight data daily
3. **Analytics DAG** - Updates ML models and predictions
4. **Notification DAG** - Manages user alerts

## 🤖 AI Agent

The intelligent agent uses LangGraph to:
- Understand user queries in natural language
- Search for alternative travel options
- Provide personalized recommendations
- Learn from user preferences

## 🧪 Testing

Run the test suite:

```bash
pytest tests/
```

With coverage:

```bash
pytest --cov=src tests/
```

## 📈 Analytics

The system tracks and analyzes:
- Flight delay patterns
- Route performance
- Airline reliability
- Weather impact
- User satisfaction

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- Aviation Edge API for flight data
- Snowflake for data warehousing
- Streamlit for the amazing UI framework
- Apache Airflow for orchestration

## 📧 Contact

For questions or support, please contact: support@flywise.app

---

**Made with ❤️ by the Flywise Team**
