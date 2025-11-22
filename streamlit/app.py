# ===== streamlit/app.py =====
"""
Flywise - Intelligent Flight Monitoring System
Main Streamlit Application with Backend Integration
"""

import streamlit as st
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from datetime import datetime, timedelta, date, time
import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.append(str(Path(__file__).parent.parent))

# Import our backend modules
from src.data.database import DatabaseManager
from src.api.flight_service import FlightService
from src.monitoring.flight_monitor import FlightMonitor

# Initialize services
@st.cache_resource
def init_services():
    """Initialize backend services"""
    db = DatabaseManager()
    flight_service = FlightService()
    monitor = FlightMonitor()
    monitor.start_monitoring()  # Start background monitoring
    return db, flight_service, monitor

db, flight_service, monitor = init_services()

# Page configuration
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
        margin-bottom: 2rem;
    }
    .status-on-time {
        color: #10b981;
        font-weight: bold;
    }
    .status-delayed {
        color: #f59e0b;
        font-weight: bold;
    }
    .status-cancelled {
        color: #ef4444;
        font-weight: bold;
    }
    .metric-card {
        background: white;
        padding: 1.5rem;
        border-radius: 10px;
        box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        margin: 0.5rem 0;
    }
    .notification-success {
        padding: 1rem;
        border-radius: 8px;
        background-color: #d1fae5;
        color: #065f46;
        border-left: 4px solid #10b981;
    }
</style>
""", unsafe_allow_html=True)

# Header
st.markdown('<h1 class="main-header">✈️ Flywise</h1>', unsafe_allow_html=True)

# Get dashboard stats
stats = db.get_dashboard_stats()

# Sidebar
with st.sidebar:
    st.header("🧭 Navigation")
    page = st.selectbox(
        "Select Page",
        ["📊 Dashboard", "🛫 Monitor Flight", "📍 Active Flights", "💬 AI Assistant", "📈 Analytics"],
        label_visibility="collapsed"
    )
    
    st.divider()
    
    # Quick Stats
    st.header("⚡ Live Stats")
    col1, col2 = st.columns(2)
    with col1:
        st.metric("Active Flights", stats['total_flights_today'], "")
    with col2:
        st.metric("Delays", stats['active_delays'], "")
    
    st.metric("Avg Delay", f"{stats['average_delay_minutes']} min", "")
    st.metric("Notifications", stats['notifications_sent'], "")
    
    st.divider()
    
    # Monitoring Status
    if monitor.monitoring_active:
        st.success("🟢 Monitoring Active")
    else:
        st.error("🔴 Monitoring Inactive")
        if st.button("Start Monitoring"):
            monitor.start_monitoring()
            st.rerun()
    
    st.caption(f"Last updated: {datetime.now().strftime('%H:%M:%S')}")

# Page routing
if page == "📊 Dashboard":
    st.header("📊 Real-Time Flight Dashboard")
    
    # Top metrics
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Total Flights Today", stats['total_flights_today'], "")
    with col2:
        on_time_pct = round(stats['on_time_percentage'], 1)
        st.metric("On-Time Performance", f"{on_time_pct}%", f"{on_time_pct-80:+.1f}%")
    with col3:
        st.metric("Average Delay", f"{stats['average_delay_minutes']} min", "")
    with col4:
        st.metric("Notifications Sent", stats['notifications_sent'], "")
    
    st.divider()
    
    # Flight Status History
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.subheader("📜 Recent Flight Status Updates")
        history = db.get_flight_history()
        
        if history:
            # Convert to DataFrame for display
            df_history = pd.DataFrame(history)
            
            # Format the display
            display_cols = ['flight_iata', 'status', 'delay_minutes', 'checked_at']
            if all(col in df_history.columns for col in display_cols):
                df_display = df_history[display_cols].head(10)
                df_display['checked_at'] = pd.to_datetime(df_display['checked_at']).dt.strftime('%H:%M:%S')
                df_display.columns = ['Flight', 'Status', 'Delay (min)', 'Time']
                
                # Apply color coding
                def color_status(val):
                    if val == 'ON_TIME':
                        return 'background-color: #d1fae5'
                    elif val == 'DELAYED':
                        return 'background-color: #fed7aa'
                    elif val == 'CANCELLED':
                        return 'background-color: #fee2e2'
                    return ''
                
                styled_df = df_display.style.applymap(color_status, subset=['Status'])
                st.dataframe(styled_df, use_container_width=True, hide_index=True)
            else:
                st.info("No flight updates yet")
        else:
            st.info("Start monitoring flights to see updates here")
    
    with col2:
        st.subheader("📊 Status Distribution")
        
        if history:
            status_counts = pd.DataFrame(history)['status'].value_counts()
            
            fig = px.pie(
                values=status_counts.values,
                names=status_counts.index,
                color_discrete_map={
                    'ON_TIME': '#10b981',
                    'DELAYED': '#f59e0b',
                    'CANCELLED': '#ef4444',
                    'UNKNOWN': '#6b7280'
                }
            )
            fig.update_traces(textposition='inside', textinfo='percent+label')
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No data available yet")
    
    # Monitored Flights Table
    st.subheader("✈️ Currently Monitored Flights")
    active_flights = db.get_active_flights()
    
    if active_flights:
        df_active = pd.DataFrame(active_flights)
        display_cols = ['flight_iata', 'departure_iata', 'arrival_iata', 'scheduled_departure', 'passenger_name']
        if all(col in df_active.columns for col in display_cols):
            df_display = df_active[display_cols]
            df_display['scheduled_departure'] = pd.to_datetime(df_display['scheduled_departure']).dt.strftime('%Y-%m-%d %H:%M')
            df_display.columns = ['Flight', 'From', 'To', 'Scheduled Departure', 'Passenger']
            st.dataframe(df_display, use_container_width=True, hide_index=True)
    else:
        st.info("No flights being monitored. Add a flight to start monitoring!")

elif page == "🛫 Monitor Flight":
    st.header("🛫 Add Flight to Monitor")
    
    with st.form("flight_monitor_form", clear_on_submit=True):
        st.subheader("Flight Information")
        
        col1, col2 = st.columns(2)
        
        with col1:
            flight_number = st.text_input("✈️ Flight Number (IATA)", placeholder="AA123", help="e.g., AA123, UA456")
            departure_date = st.date_input("📅 Departure Date", min_value=date.today(), value=date.today())
            departure_time = st.time_input("🕐 Departure Time", value=time(14, 0))
        
        with col2:
            departure_airport = st.text_input("🛫 From (IATA)", placeholder="JFK", help="3-letter airport code")
            arrival_airport = st.text_input("🛬 To (IATA)", placeholder="LAX", help="3-letter airport code")
            passenger_name = st.text_input("👤 Passenger Name", placeholder="John Doe")
        
        st.divider()
        st.subheader("Notification Settings")
        
        col3, col4 = st.columns(2)
        with col3:
            email = st.text_input("📧 Email for Notifications*", placeholder="john@example.com")
            phone = st.text_input("📱 Phone (Optional)", placeholder="+1234567890")
        
        with col4:
            threshold = st.slider("⏱️ Delay Notification Threshold", 15, 120, 40, 5, 
                                help="You'll be notified when delay exceeds this threshold (minutes)")
            st.info(f"You'll be notified if delay > {threshold} minutes")
        
        submitted = st.form_submit_button("🚀 Start Monitoring", type="primary", use_container_width=True)
        
        if submitted:
            # Validation
            if not all([flight_number, departure_airport, arrival_airport, email]):
                st.error("❌ Please fill in all required fields")
            else:
                # Combine date and time
                scheduled_departure = datetime.combine(departure_date, departure_time)
                
                # Add to monitoring
                try:
                    monitor_id = db.add_monitored_flight(
                        user_email=email,
                        flight_iata=flight_number.upper(),
                        departure_iata=departure_airport.upper(),
                        arrival_iata=arrival_airport.upper(),
                        scheduled_departure=scheduled_departure,
                        passenger_name=passenger_name,
                        delay_threshold=threshold
                    )
                    
                    st.success(f"""
                    ✅ Successfully added flight to monitoring!
                    
                    **Flight:** {flight_number.upper()}  
                    **Route:** {departure_airport.upper()} → {arrival_airport.upper()}  
                    **Departure:** {scheduled_departure.strftime('%Y-%m-%d %H:%M')}  
                    **Email:** {email}
                    
                    You'll receive notifications if the flight is delayed by more than {threshold} minutes or cancelled.
                    """)
                    
                    # Check initial status
                    with st.spinner("Checking current flight status..."):
                        status = flight_service.get_flight_status(
                            flight_iata=flight_number.upper(),
                            departure_iata=departure_airport.upper(),
                            arrival_iata=arrival_airport.upper()
                        )
                        
                        # Update database with initial status
                        db.update_flight_status(
                            flight_iata=flight_number.upper(),
                            status=status['status'],
                            delay_minutes=status.get('delay_minutes', 0),
                            raw_data=status
                        )
                        
                        # Display status
                        if status['status'] == 'ON_TIME':
                            st.info(f"✅ Flight is currently **ON TIME**")
                        elif status['status'] == 'DELAYED':
                            st.warning(f"⚠️ Flight is **DELAYED** by {status['delay_minutes']} minutes")
                        elif status['status'] == 'CANCELLED':
                            st.error(f"❌ Flight is **CANCELLED**")
                        
                        if status.get('is_mock'):
                            st.caption("ℹ️ Using mock data for demonstration")
                    
                except Exception as e:
                    st.error(f"❌ Error adding flight: {str(e)}")

elif page == "📍 Active Flights":
    st.header("📍 Active Flight Monitoring")
    
    active_flights = db.get_active_flights()
    
    if not active_flights:
        st.info("No flights currently being monitored. Add a flight to get started!")
    else:
        st.success(f"Monitoring {len(active_flights)} active flights")
        
        for flight in active_flights:
            with st.expander(f"✈️ {flight['flight_iata']} - {flight['departure_iata']} → {flight['arrival_iata']}"):
                col1, col2, col3 = st.columns(3)
                
                with col1:
                    st.write("**Flight Details:**")
                    st.write(f"Flight: {flight['flight_iata']}")
                    st.write(f"Route: {flight['departure_iata']} → {flight['arrival_iata']}")
                    st.write(f"Passenger: {flight.get('passenger_name', 'N/A')}")
                
                with col2:
                    st.write("**Schedule:**")
                    dep_time = datetime.fromisoformat(str(flight['scheduled_departure']))
                    st.write(f"Date: {dep_time.strftime('%Y-%m-%d')}")
                    st.write(f"Time: {dep_time.strftime('%H:%M')}")
                    st.write(f"Threshold: {flight['delay_threshold']} min")
                
                with col3:
                    st.write("**Actions:**")
                    if st.button(f"Check Status", key=f"check_{flight['monitor_id']}"):
                        with st.spinner("Checking..."):
                            status = flight_service.get_flight_status(
                                flight_iata=flight['flight_iata'],
                                departure_iata=flight['departure_iata'],
                                arrival_iata=flight['arrival_iata']
                            )
                            
                            if status['status'] == 'ON_TIME':
                                st.success("✅ On Time")
                            elif status['status'] == 'DELAYED':
                                st.warning(f"⚠️ Delayed {status['delay_minutes']} min")
                            else:
                                st.error(f"❌ {status['status']}")
                    
                    if st.button(f"Find Alternatives", key=f"alt_{flight['monitor_id']}"):
                        alternatives = flight_service.search_alternative_flights(
                            flight['departure_iata'],
                            flight['arrival_iata'],
                            dep_time
                        )
                        
                        st.write("**Alternative Flights:**")
                        for alt in alternatives[:3]:
                            alt_time = datetime.fromisoformat(alt['scheduled_departure'])
                            st.write(f"• {alt['flight_iata']} at {alt_time.strftime('%H:%M')} - ${alt['price_estimate']}")

elif page == "💬 AI Assistant":
    st.header("💬 AI Travel Assistant")
    
    st.info("""
    🤖 **AI Assistant Features** (Coming Soon)
    - Natural language flight queries
    - Intelligent alternative recommendations
    - Multi-modal travel planning
    - Personalized suggestions based on preferences
    """)
    
    # Initialize chat
    if "messages" not in st.session_state:
        st.session_state.messages = [
            {"role": "assistant", "content": "Hello! I'm your AI travel assistant. I can help you check flight status, find alternatives, and plan your journey. What would you like to know?"}
        ]
    
    # Display messages
    for message in st.session_state.messages:
        with st.chat_message(message["role"]):
            st.write(message["content"])
    
    # Chat input
    if prompt := st.chat_input("Ask about flights, delays, or alternatives..."):
        st.session_state.messages.append({"role": "user", "content": prompt})
        with st.chat_message("user"):
            st.write(prompt)
        
        # Simple response logic
        with st.chat_message("assistant"):
            response = ""
            
            if "status" in prompt.lower() or "delay" in prompt.lower():
                active = db.get_active_flights()
                if active:
                    response = f"You have {len(active)} flights being monitored. "
                    delays = [f for f in active if db.get_flight_history(f['flight_iata'])]
                    if delays:
                        response += f"{len(delays)} flights have recent updates. Would you like details?"
                    else:
                        response += "All flights appear to be on schedule."
                else:
                    response = "You don't have any flights being monitored. Would you like to add one?"
            
            elif "alternative" in prompt.lower() or "other" in prompt.lower():
                response = "I can help you find alternatives. Which route are you interested in? Please specify departure and arrival airports."
            
            elif "add" in prompt.lower() or "monitor" in prompt.lower():
                response = "To add a flight, please go to the 'Monitor Flight' page or tell me the flight number and I can guide you."
            
            else:
                response = "I can help you with flight monitoring, checking delays, and finding alternatives. What specific information do you need?"
            
            st.write(response)
            st.session_state.messages.append({"role": "assistant", "content": response})

elif page == "📈 Analytics":
    st.header("📈 Flight Analytics & Insights")
    
    tab1, tab2, tab3 = st.tabs(["Flight History", "Route Analysis", "Predictions"])
    
    with tab1:
        st.subheader("📊 Flight Status History")
        
        history = db.get_flight_history()
        if history:
            df = pd.DataFrame(history)
            
            # Status over time
            df['checked_at'] = pd.to_datetime(df['checked_at'])
            df['hour'] = df['checked_at'].dt.hour
            
            status_by_hour = df.groupby(['hour', 'status']).size().unstack(fill_value=0)
            
            fig = go.Figure()
            for status in status_by_hour.columns:
                fig.add_trace(go.Scatter(
                    x=status_by_hour.index,
                    y=status_by_hour[status],
                    mode='lines+markers',
                    name=status,
                    line=dict(width=2)
                ))
            
            fig.update_layout(
                title="Flight Status by Hour",
                xaxis_title="Hour of Day",
                yaxis_title="Number of Flights",
                hovermode='x unified'
            )
            
            st.plotly_chart(fig, use_container_width=True)
            
            # Delay distribution
            if 'delay_minutes' in df.columns:
                delays = df[df['delay_minutes'] > 0]['delay_minutes']
                if not delays.empty:
                    fig2 = px.histogram(delays, x='delay_minutes', nbins=20,
                                       title="Delay Distribution",
                                       labels={'delay_minutes': 'Delay (minutes)', 'count': 'Frequency'})
                    st.plotly_chart(fig2, use_container_width=True)
        else:
            st.info("No historical data available yet")
    
    with tab2:
        st.subheader("🗺️ Route Analysis")
        
        # Sample route analysis
        routes = ['JFK-LAX', 'ORD-SFO', 'ATL-BOS', 'DEN-SEA', 'MIA-NYC']
        
        if st.selectbox("Select Route", routes):
            route_parts = routes[0].split('-')
            stats = flight_service.get_route_stats(route_parts[0], route_parts[1])
            
            col1, col2, col3 = st.columns(3)
            with col1:
                st.metric("Avg Delay", f"{stats['average_delay']} min")
            with col2:
                st.metric("On-Time %", f"{stats['on_time_percentage']}%")
            with col3:
                st.metric("Cancel Rate", f"{stats['cancellation_rate']}%")
            
            st.info(f"**Best time to fly:** {stats['best_time_to_fly']}")
            st.info(f"**Busiest day:** {stats['busiest_day']}")
            
            if stats['alternative_transport']['driving_feasible']:
                st.success(f"🚗 Driving is feasible: ~{stats['alternative_transport']['driving_hours']} hours")
    
    with tab3:
        st.subheader("🔮 Delay Predictions")
        st.info("Machine learning predictions will be available after collecting sufficient historical data")
        
        # Placeholder for ML predictions
        st.metric("Tomorrow's Delay Risk", "Moderate", "↑ vs today")
        st.progress(0.65, text="65% chance of delays for afternoon flights")

# Footer
st.divider()
st.markdown(
    """
    <div style='text-align: center; color: #666;'>
        <p>Flywise v1.0 | Real-time Monitoring Active | Made with ❤️</p>
    </div>
    """,
    unsafe_allow_html=True
)