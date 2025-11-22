"""
Email notification service
"""

import os
import logging
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Optional

logger = logging.getLogger(__name__)

class EmailService:
    """Handles email notifications"""
    
    def __init__(self):
        self.smtp_server = os.environ.get('SMTP_SERVER', 'smtp.gmail.com')
        self.smtp_port = int(os.environ.get('SMTP_PORT', '587'))
        self.smtp_username = os.environ.get('SMTP_USERNAME')
        self.smtp_password = os.environ.get('SMTP_PASSWORD')
        self.from_email = os.environ.get('FROM_EMAIL', 'notifications@flywise.app')
        self.enabled = all([self.smtp_username, self.smtp_password])
        
        if not self.enabled:
            logger.warning("Email service disabled - credentials not configured")
    
    def send_notification(
        self, 
        to_email: str, 
        subject: str, 
        message: str,
        is_html: bool = False
    ) -> bool:
        """Send email notification"""
        
        if not self.enabled:
            logger.info(f"Email would be sent to {to_email}: {subject}")
            return True  # Simulate success in development
        
        try:
            msg = MIMEMultipart('alternative')
            msg['From'] = self.from_email
            msg['To'] = to_email
            msg['Subject'] = subject
            
            if is_html:
                msg.attach(MIMEText(self._create_html_template(message), 'html'))
            else:
                msg.attach(MIMEText(message, 'plain'))
            
            with smtplib.SMTP(self.smtp_server, self.smtp_port) as server:
                server.starttls()
                server.login(self.smtp_username, self.smtp_password)
                server.send_message(msg)
            
            logger.info(f"Email sent to {to_email}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to send email: {e}")
            return False
    
    def _create_html_template(self, message: str) -> str:
        """Create HTML email template"""
        return f"""
        <!DOCTYPE html>
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; }}
                .header {{ background: linear-gradient(90deg, #667eea 0%, #764ba2 100%); 
                          color: white; padding: 20px; text-align: center; }}
                .content {{ padding: 20px; }}
                .button {{ background-color: #667eea; color: white; padding: 12px 24px;
                          text-decoration: none; border-radius: 5px; display: inline-block;
                          margin: 20px 0; }}
            </style>
        </head>
        <body>
            <div class="header">
                <h1>✈️ Flywise Alert</h1>
            </div>
            <div class="content">
                <p>{message}</p>
                <a href="http://localhost:8501" class="button">Open Flywise Dashboard</a>
            </div>
        </body>
        </html>
        """