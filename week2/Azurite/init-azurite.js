const http = require("http");
const crypto = require("crypto");

const account = "devstoreaccount1";
const accountKey =
  "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const apiVersion = "2020-04-08";
const containers = ["temp-storage"];

function createAuthorizationHeader(containerName, date) {
  const canonicalizedHeaders =
    `x-ms-date:${date}\n` + `x-ms-version:${apiVersion}\n`;
  const canonicalizedResource =
    `/${account}/${account}/${containerName}\nrestype:container`;
  const stringToSign = [
    "PUT",
    "",
    "",
    "",
    "",
    "",
    "",
    "",
    "",
    "",
    "",
    "",
    canonicalizedHeaders + canonicalizedResource,
  ].join("\n");
  const signature = crypto
    .createHmac("sha256", Buffer.from(accountKey, "base64"))
    .update(stringToSign, "utf8")
    .digest("base64");

  return `SharedKey ${account}:${signature}`;
}

function createContainer(name) {
  const date = new Date().toUTCString();
  const req = http.request(
    {
      hostname: "127.0.0.1",
      port: 10000,
      path: `/${account}/${name}?restype=container`,
      method: "PUT",
      headers: {
        "Content-Length": 0,
        "x-ms-date": date,
        "x-ms-version": apiVersion,
        Authorization: createAuthorizationHeader(name, date),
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