import pickle
from pathlib import Path
from beartype import beartype
from typing import Literal

from google_auth_oauthlib.flow import InstalledAppFlow
from google.auth.transport.requests import Request
from google.oauth2 import service_account


@beartype
class Authenticator:
    def __init__(self, secrets_dir: str,
                 service_account_fname: str = 'databricks-ingestion-sa.json',
                 oauth_token_fname: str = 'token.pkl',
                 client_secret_fname: str = 'client_secrets.json',
                 method: Literal['oauth2', 'service_account'] = 'oauth2',
                 IMPERSONATE_USER: str = None,
                 scopes: list = None):
        
        if not scopes: self.default_scopes = [
            # "https://www.googleapis.com/auth/drive",  # full access
            "https://www.googleapis.com/auth/forms.responses.readonly"
        ]

        else: self.default_scopes = scopes

        self.secrets_dir = Path(secrets_dir)
        self.client_secret_fname = client_secret_fname
        self.service_account_path = self.secrets_dir / service_account_fname
        self.oauth_token_path = self.secrets_dir / oauth_token_fname
        self.client_secret_path = self.secrets_dir / client_secret_fname
        self.method = method
        self.IMPERSONATE_USER = IMPERSONATE_USER

        self.creds = None
        
        # Print important initialization parameters
        print(f"::::> Authenticator initialized with:")
        print(f"     - secrets_dir: {self.secrets_dir}")
        print(f"     - method: {self.method}")
        print(f"     - service_account_path: {self.service_account_path}")
        print(f"     - oauth_token_path: {self.oauth_token_path}")
        print(f"     - client_secret_path: {self.client_secret_path}")
        if self.IMPERSONATE_USER:
            print(f"     - IMPERSONATE_USER: {self.IMPERSONATE_USER}")
        print(f"     - default_scopes: {self.default_scopes}")

    def authenticate(self, SCOPES: list = []):
        scopes = self.default_scopes if not SCOPES else SCOPES
        print(f"::::> Authenticating with method: {self.method}")
        print(f"     - scopes: {scopes}")

        if self.method == 'service_account':
            if not self.IMPERSONATE_USER: 
                raise AttributeError("Missing attribute: IMPERSONATE_USER")
            try:
                self.creds = service_account.Credentials.from_service_account_file(
                    self.service_account_path,
                    scopes=scopes
                ).with_subject(self.IMPERSONATE_USER)
                print(f"::::> Authenticated with service account: {self.service_account_path}")
                return self.creds
            except Exception as e:
                print(f"XXXX> Service account authentication failed: {e}")
                return None

        elif self.method == 'oauth2':
            # Check if token file exists
            if not self.oauth_token_path.exists():
                # Token file not found, check for client_secrets file
                if not self.client_secret_path.exists():
                    print(f"XXXX> Token file not found at {self.oauth_token_path}")
                    print(f"XXXX> Client secrets file not found at {self.client_secret_path}")
                    print(f"XXXX> Please provide client_secret.json file to generate token.")
                    return None
                
                # Client secrets found, generate token
                print(f"::::> Token file not found. Generating new token using client secrets...")
                return self.generate_token(str(self.secrets_dir), self.client_secret_path.name, scopes)
            
            try:
                with open(self.oauth_token_path, 'rb') as token_file:
                    self.creds = pickle.load(token_file)

                if self.creds and self.creds.expired and self.creds.refresh_token:
                    print("Token is expired, refreshing...")
                    self.creds.refresh(Request())
                    with open(self.oauth_token_path, 'wb') as token_file:
                        pickle.dump(self.creds, token_file)
                    print(f"::::> {self.oauth_token_path} updated successfully.")

                print(f"::::> Authenticated with OAuth token: {self.oauth_token_path}")
                return self.creds

            except FileNotFoundError:
                # This shouldn't happen since we check exists() above, but handle it anyway
                if not self.client_secret_path.exists():
                    print(f"XXXX> Token file not found at {self.oauth_token_path}")
                    print(f"XXXX> Client secrets file not found at {self.client_secret_path}")
                    print(f"XXXX> Please provide client_secret.json file to generate token.")
                    return None
                print(f"::::> Token file not found. Generating new token using client secrets...")
                return self.generate_token(str(self.secrets_dir), self.client_secret_path.name, scopes)
            except Exception as e:
                print(f"XXXX> OAuth2 authentication failed: {e}")
                return None

        else:
            print(f"XXXX> Invalid method '{self.method}'. Use 'service_account' or 'oauth2'.")
            return None

    def generate_token(self, secrets_dir: str = None, client_secret_fname: str = None, SCOPES: list = []):
        if not secrets_dir: secrets_dir = self.secrets_dir
        if not client_secret_fname: client_secret_fname = self.client_secret_fname

        client_secret_fpath = secrets_dir / client_secret_fname
        # oauth_token_fpath = secrets_dir / client_secret_fname

        scopes = self.default_scopes if not SCOPES else SCOPES
        print(f"::::> Generating token with:")
        print(f"     - client_secret_path: {client_secret_fpath}")
        print(f"     - scopes: {scopes}")

        flow = InstalledAppFlow.from_client_secrets_file(
            str(client_secret_fpath),
            scopes=scopes
        )
        self.creds = flow.run_local_server(port=8080, prompt='consent', access_type='offline')

        with open(self.oauth_token_path, 'wb') as token_file:
            pickle.dump(self.creds, token_file)

        print(f"::::> Token generated and saved to {self.oauth_token_path}")
        return self.creds