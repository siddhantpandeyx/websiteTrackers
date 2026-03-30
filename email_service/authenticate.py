from pathlib import Path

from google_auth_oauthlib.flow import InstalledAppFlow
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials

# Same directory as this file (works no matter what cwd is)
_SERVICE_DIR = Path(__file__).resolve().parent
CREDENTIALS_PATH = _SERVICE_DIR / "credentials.json"
TOKEN_PATH = _SERVICE_DIR / "token.json"

# Define the Gmail API scope
SCOPES = ["https://www.googleapis.com/auth/gmail.send"]


def authenticate_gmail():
    """Authenticate the user and save the credentials."""
    creds = None
    if TOKEN_PATH.exists():
        creds = Credentials.from_authorized_user_file(str(TOKEN_PATH), SCOPES)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file(
                str(CREDENTIALS_PATH), SCOPES
            )
            creds = flow.run_local_server(port=0)

        with open(TOKEN_PATH, "w", encoding="utf-8") as token:
            token.write(creds.to_json())

    print("Authentication successful!")
    return creds


if __name__ == "__main__":
    authenticate_gmail()
