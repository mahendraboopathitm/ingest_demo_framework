"""
Google OAuth 2.0 Refresh Token Generator
Run this script locally to generate a refresh token for Google Analytics 4 or Google Ads.
"""
import sys
import webbrowser
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs, urlencode
import urllib.request
import json
import threading

# ---- Configuration ----
REDIRECT_URI = "http://localhost:8888/callback"
AUTH_URL = "https://accounts.google.com/o/oauth2/auth"
TOKEN_URL = "https://oauth2.googleapis.com/token"

SCOPES = {
    "1": {
        "name": "Google Analytics 4",
        "scope": "https://www.googleapis.com/auth/analytics.readonly"
    },
    "2": {
        "name": "Google Ads",
        "scope": "https://www.googleapis.com/auth/adwords"
    }
}

auth_code = None

class CallbackHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        global auth_code
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        if "code" in params:
            auth_code = params["code"][0]
            self.send_response(200)
            self.send_header("Content-type", "text/html")
            self.end_headers()
            self.wfile.write(b"""
                <html><body style='font-family:sans-serif;text-align:center;margin-top:60px'>
                <h2 style='color:green'>&#10003; Authentication Successful!</h2>
                <p>You can close this browser tab and return to your terminal.</p>
                </body></html>
            """)
        else:
            self.send_response(400)
            self.end_headers()

    def log_message(self, format, *args):
        pass  # suppress server logs


def exchange_code_for_token(code, client_id, client_secret):
    data = urlencode({
        "code": code,
        "client_id": client_id,
        "client_secret": client_secret,
        "redirect_uri": REDIRECT_URI,
        "grant_type": "authorization_code"
    }).encode()
    req = urllib.request.Request(TOKEN_URL, data=data, method="POST")
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read().decode())


def main():
    print("=" * 50)
    print("  Google OAuth 2.0 Refresh Token Generator")
    print("=" * 50)
    print("\nSelect the API to authenticate for:")
    for key, val in SCOPES.items():
        print(f"  {key}) {val['name']}")

    choice = input("\nEnter choice (1 or 2): ").strip()
    if choice not in SCOPES:
        print("Invalid choice. Exiting.")
        sys.exit(1)

    api_name = SCOPES[choice]["name"]
    scope = SCOPES[choice]["scope"]

    client_id = input("\nEnter Google Client ID: ").strip()
    client_secret = input("Enter Google Client Secret: ").strip()

    if not client_id or not client_secret:
        print("Client ID and Secret are required. Exiting.")
        sys.exit(1)

    # Build auth URL
    params = urlencode({
        "client_id": client_id,
        "redirect_uri": REDIRECT_URI,
        "response_type": "code",
        "scope": scope,
        "access_type": "offline",
        "prompt": "consent"
    })
    url = f"{AUTH_URL}?{params}"

    print(f"\nStarting local server on port 8888...")
    server = HTTPServer(("localhost", 8888), CallbackHandler)

    print(f"Opening browser for {api_name} authentication...")
    print(f"\nIf browser does not open, manually visit:\n{url}\n")
    webbrowser.open(url)

    print("Waiting for you to complete login in browser...")
    server.handle_request()  # handle one request then stop

    if not auth_code:
        print("ERROR: Did not receive auth code. Please try again.")
        sys.exit(1)

    print("\nExchanging authorization code for tokens...")
    try:
        tokens = exchange_code_for_token(auth_code, client_id, client_secret)
    except Exception as e:
        print(f"ERROR exchanging code: {e}")
        sys.exit(1)

    refresh_token = tokens.get("refresh_token")
    if not refresh_token:
        print("ERROR: No refresh token returned. Make sure you used 'prompt=consent'.")
        sys.exit(1)

    print("\n" + "=" * 50)
    print("  AUTHENTICATION SUCCESSFUL!")
    print("=" * 50)
    print(f"\nYour {api_name} Refresh Token:\n")
    print(f"  {refresh_token}")
    print("\n" + "=" * 50)
    print("\nNext step — store it in Databricks secrets:")
    if choice == "1":
        print(f'  databricks secrets put-secret customer_a_secrets google_ga4_refresh_token --string-value "{refresh_token}"')
    else:
        print(f'  databricks secrets put-secret customer_a_secrets google_ads_refresh_token --string-value "{refresh_token}"')


if __name__ == "__main__":
    main()
