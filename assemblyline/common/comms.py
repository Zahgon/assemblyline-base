import smtplib

from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from notifications_python_client.notifications import NotificationsAPIClient
from textwrap import dedent

from assemblyline.common import forge

config = forge.get_config()










