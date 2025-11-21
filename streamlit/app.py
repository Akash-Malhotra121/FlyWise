import streamlit as st
import pandas as pd
from datetime import datetime, timedelta
import plotly.graph_objects as go
import plotly.express as px

st.set_page_config(
    page_title="Flywise - Flight Monitor",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 3rem;
        font-weight: bold;
        background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        padding: 1rem;
    }
    .metric-card {
        background: white;
        padding: 1rem;
        border-radius: 10px;
        box-shadow: 0 2px 4px rgba(0,0,0,0.1);
    }
</style>
""", unsafe_allow_html=True)

# Header
st.markdown('<h1 class="main-header">✈️ Flywise</h1>', unsafe_allow_html=True)
st.markdown("### Intelligent Flight Monitoring & Travel Assistant")

# Sidebar
with st.sidebar:
    st.header("🧭 Navigation")
    page = st.radio(
        "Select Page",
        ["📊 Dashboard", "🛫 Flight Monitor", "💬 AI Assistant", "📈 Analytics"],
        label_visibility="collapsed"
    )
    
    st.divider()
    
    st.header("⚡ Quick Stats")
    col1, col2 = st.columns(2)
    with col1:
        st.metric("Active Flights", "12", "↑3")
    with col2:
        st.metric("Delays", "3", "↓1")
    
    st.divider()
    st.caption("Last updated: " + datetime.now().strftime("%H:%M:%S"))

# Main content router
if page == "📊 Dashboard":
    st.header("📊 Real-Time Dashboard")
    
    # Metrics row
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Flights Today", "156", "+12%")
    with col2:
        st.metric("On-Time Performance", "78%", "-3%")
    with col3:
        st.metric("Avg Delay", "23 min", "+5 min")
    with col4:
        st.metric("Cancellations", "4", "0")
    
    st.divider()
    
    # Charts
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Flight Status Distribution")
        status_data = pd.DataFrame({
            'Status': ['On Time', 'Delayed', 'Cancelled', 'Unknown'],
            'Count': [78, 15, 4, 3]
        })
        fig = px.pie(status_data, values='Count', names='Status', 
                     color_discrete_map={'On Time':'#10b981', 'Delayed':'#f59e0b', 
                                        'Cancelled':'#ef4444', 'Unknown':'#6b7280'})
        st.plotly_chart(fig, use_container_width=True)
    
    with col2:
        st.subheader("Hourly Delay Trend")
        hours = list(range(24))
        delays = [5, 3, 2, 4, 8, 15, 25, 30, 28, 22, 18, 20, 
                 25, 28, 32, 35, 30, 25, 20, 15, 12, 10, 8, 6]
        
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=hours, y=delays, mode='lines+markers',
                                 name='Avg Delay (min)', line=dict(color='#667eea', width=3)))
        fig.update_layout(xaxis_title="Hour of Day", yaxis_title="Average Delay (minutes)")
        st.plotly_chart(fig, use_container_width=True)
    
    # Recent Alerts
    st.subheader("🚨 Recent Alerts")
    alerts_df = pd.DataFrame({
        'Time': ['10:45', '10:30', '10:15', '09:50'],
        'Flight': ['AA123', 'UA456', 'DL789', 'SW012'],
        'Route': ['JFK→LAX', 'ORD→SFO', 'ATL→BOS', 'DEN→SEA'],
        'Status': ['Delayed 45min', 'Cancelled', 'Delayed 20min', 'Gate Change'],
        'Action': ['Notified', 'Alt. Found', 'Monitoring', 'Notified']
    })
    st.dataframe(alerts_df, use_container_width=True, hide_index=True)

elif page == "🛫 Flight Monitor":
    st.header("🛫 Flight Monitoring Setup")
    
    tab1, tab2 = st.tabs(["Add New Flight", "Active Monitors"])
    
    with tab1:
        with st.form("flight_monitor_form"):
            st.subheader("Monitor a New Flight")
            
            col1, col2 = st.columns(2)
            
            with col1:
                flight_number = st.text_input("✈️ Flight Number (IATA)", placeholder="AA123")
                departure_date = st.date_input("📅 Departure Date", min_value=datetime.today())
                departure_time = st.time_input("🕐 Departure Time")
            
            with col2:
                departure_airport = st.text_input("🛫 From (IATA)", placeholder="JFK")
                arrival_airport = st.text_input("🛬 To (IATA)", placeholder="LAX")
                passenger_name = st.text_input("👤 Passenger Name", placeholder="John Doe")
            
            st.divider()
            
            col3, col4 = st.columns(2)
            with col3:
                email = st.text_input("📧 Email for Notifications")
                phone = st.text_input("📱 Phone (Optional)", placeholder="+1234567890")
            
            with col4:
                threshold = st.slider("⏱️ Delay Threshold (minutes)", 15, 120, 40)
                st.caption("You'll be notified when delay exceeds this threshold")
            
            preferences = st.multiselect(
                "🔔 Notification Preferences",
                ["Email", "SMS", "Push Notification", "WhatsApp"],
                default=["Email"]
            )
            
            submitted = st.form_submit_button("🚀 Start Monitoring", type="primary", use_container_width=True)
            
            if submitted:
                if flight_number and departure_airport and arrival_airport and email:
                    st.success(f"✅ Now monitoring flight {flight_number} from {departure_airport} to {arrival_airport}")
                    st.info("You'll receive notifications at: " + email)
                else:
                    st.error("Please fill in all required fields")
    
    with tab2:
        st.subheader("Currently Monitored Flights")
        
        monitored_flights = pd.DataFrame({
            'Flight': ['AA123', 'UA456', 'DL789'],
            'Route': ['JFK→LAX', 'ORD→SFO', 'ATL→BOS'],
            'Departure': ['14:30', '16:45', '18:20'],
            'Status': ['✅ On Time', '⚠️ Delayed 25min', '✅ On Time'],
            'Passenger': ['John Doe', 'Jane Smith', 'Bob Johnson']
        })
        
        st.dataframe(monitored_flights, use_container_width=True, hide_index=True)

elif page == "💬 AI Assistant":
    st.header("💬 AI Travel Assistant")
    
    # Initialize chat history
    if "messages" not in st.session_state:
        st.session_state.messages = [
            {"role": "assistant", "content": "Hello! I'm your AI travel assistant. I can help you with flight delays, alternative routes, and travel recommendations. How can I assist you today?"}
        ]
    
    # Display chat history
    for message in st.session_state.messages:
        with st.chat_message(message["role"]):
            st.write(message["content"])
    
    # Chat input
    if prompt := st.chat_input("Ask about flights, delays, or alternatives..."):
        # Add user message
        st.session_state.messages.append({"role": "user", "content": prompt})
        with st.chat_message("user"):
            st.write(prompt)
        
        # Generate response (placeholder - will connect to actual agent)
        with st.chat_message("assistant"):
            if "delay" in prompt.lower():
                response = "I can see you're concerned about delays. Let me check the current status of your flights and suggest alternatives if needed."
            elif "alternative" in prompt.lower():
                response = "I'll help you find alternative routes. Could you tell me your departure and arrival cities?"
            else:
                response = "I'm here to help with your travel needs. Feel free to ask about flight status, delays, or alternative travel options."
            
            st.write(response)
            st.session_state.messages.append({"role": "assistant", "content": response})

elif page == "📈 Analytics":
    st.header("📈 Flight Analytics & Insights")
    
    tab1, tab2, tab3, tab4 = st.tabs(["Route Analysis", "Airline Performance", "Delay Patterns", "Predictions"])
    
    with tab1:
        st.subheader("Popular Routes Analysis")
        
        routes_data = pd.DataFrame({
            'Route': ['JFK-LAX', 'ORD-SFO', 'ATL-BOS', 'DEN-SEA', 'MIA-NYC'],
            'Flights': [45, 38, 32, 28, 25],
            'Avg Delay': [22, 18, 25, 15, 30],
            'On-Time %': [72, 78, 68, 82, 65]
        })
        
        fig = px.bar(routes_data, x='Route', y='Flights', color='On-Time %',
                    color_continuous_scale='RdYlGn', title="Route Performance")
        st.plotly_chart(fig, use_container_width=True)
    
    with tab2:
        st.subheader("Airline On-Time Performance")
        
        airlines = ['American', 'United', 'Delta', 'Southwest', 'JetBlue']
        performance = [75, 72, 78, 82, 68]
        
        fig = go.Figure([go.Bar(x=airlines, y=performance, 
                                marker_color=['#0078d2', '#002244', '#003366', '#f9b612', '#003876'])])
        fig.update_layout(title="On-Time Performance by Airline (%)",
                         yaxis_title="On-Time Percentage")
        st.plotly_chart(fig, use_container_width=True)
    
    with tab3:
        st.subheader("Delay Pattern Analysis")
        
        col1, col2 = st.columns(2)
        with col1:
            st.info("📊 Most delays occur during:")
            st.metric("Peak Hours", "3PM - 7PM")
            st.metric("Worst Day", "Friday")
            st.metric("Worst Month", "July")
        
        with col2:
            st.info("🎯 Delay Causes Distribution")
            causes = pd.DataFrame({
                'Cause': ['Weather', 'Air Traffic', 'Mechanical', 'Crew', 'Other'],
                'Percentage': [35, 25, 20, 10, 10]
            })
            fig = px.pie(causes, values='Percentage', names='Cause')
            st.plotly_chart(fig, use_container_width=True)
    
    with tab4:
        st.subheader("🔮 Delay Predictions")
        st.info("ML-powered predictions will be available once sufficient data is collected")
        
        # Placeholder for predictions
        st.metric("Tomorrow's Delay Risk", "Moderate", "↑ vs today")
        st.progress(0.65, text="65% chance of delays at JFK tomorrow afternoon")

# Footer
st.divider()
st.markdown(
    """
    <div style='text-align: center; color: #666;'>
        <p>Flywise v1.0 | Real-time Data | AI-Powered | Made with ❤️</p>
    </div>
    """,
    unsafe_allow_html=True
)