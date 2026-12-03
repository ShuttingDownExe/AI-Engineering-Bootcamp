import time
import base64
import json
from azure.core.credentials import AccessToken, TokenCredential
from azure.storage.blob import BlobServiceClient


class LocalMockCredential(TokenCredential):
    def get_token(self, *scopes, **kwargs) -> AccessToken:
        expires_on = int(time.time()) + 3600
        header = {"alg": "none", "typ": "JWT"}
        payload = {
            "aud": "https://storage.azure.com",
            "iss": "https://sts.windows.net/00000000-0000-0000-0000-000000000000/",
            "iat": int(time.time()),
            "nbf": int(time.time()),
            "exp": expires_on,
        }
        
        def b64url(data: dict) -> str:
            raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
            return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("utf-8")

        # Unsigned JWT format: header.payload.
        fake_jwt = f"{b64url(header)}.{b64url(payload)}."
        return AccessToken(fake_jwt, expires_on)

# Swap LocalMockCredential() for DefaultAzureCredential() in production
account_url = "https://127.0.0.1:10000/devstoreaccount1"
blob_service_client = BlobServiceClient(account_url, credential=LocalMockCredential())

container_client = blob_service_client.get_container_client("my-container")

with open("sample.txt", "rb") as data:
    container_client.upload_blob(name="sample.txt", data=data, overwrite=True)
