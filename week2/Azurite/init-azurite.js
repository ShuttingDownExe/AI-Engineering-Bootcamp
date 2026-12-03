const https = require("https");

const account = "devstoreaccount1";
const containers = ["temp-storage"];

function createMockJwt() {
  const b64url = (obj) =>
    Buffer.from(JSON.stringify(obj)).toString("base64url");
  const now = Math.floor(Date.now() / 1000);
  const header = { alg: "none", typ: "JWT" };
  const payload = {
    aud: "https://storage.azure.com",
    iss: "https://sts.windows.net/00000000-0000-0000-0000-000000000000/",
    iat: now,
    nbf: now,
    exp: now + 3600,
  };
  return `${b64url(header)}.${b64url(payload)}.`;
}

function createContainer(name) {
  const req = https.request(
    {
      hostname: "127.0.0.1",
      port: 10000,
      path: `/${account}/${name}?restype=container`,
      method: "PUT",
      rejectUnauthorized: false,
      headers: {
        "Content-Length": 0,
        "x-ms-version": "2020-04-08",
        Authorization: `Bearer ${createMockJwt()}`,
      },
    },
    (res) => {
      if (res.statusCode === 201 || res.statusCode === 409) {
        console.log(`Container ready: ${name}`);
      } else {
        let body = "";
        res.on("data", (chunk) => (body += chunk));
        res.on("end", () => console.error(`Failed (${res.statusCode}):`, body));
        setTimeout(() => createContainer(name), 500);
      }
    }
  );

  req.on("error", () => setTimeout(() => createContainer(name), 500));
  req.end();
}

containers.forEach(createContainer);