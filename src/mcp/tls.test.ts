import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:https";
import { expect, test } from "vitest";
import { verifiedFetch } from "./tls";

test("machine control admits verified hybrid TLS only before POST", async () => {
  const pem = execFileSync(
    "openssl",
    [
      "req",
      "-new",
      "-newkey",
      "ec",
      "-pkeyopt",
      "ec_paramgen_curve:prime256v1",
      "-x509",
      "-days",
      "1",
      "-nodes",
      "-subj",
      "/CN=localhost",
      "-addext",
      "subjectAltName=IP:127.0.0.1",
      "-keyout",
      "-",
      "-out",
      "-",
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  const ca = Buffer.from(
    pem.toString().slice(pem.indexOf("-----BEGIN CERTIFICATE")),
  );
  const send = verifiedFetch(ca);
  const post = {
    method: "POST",
    body: new URLSearchParams({ scope: "machine.pair" }),
  };
  await expect(send("http://127.0.0.1/", post)).rejects.toThrow(
    "HTTPS required",
  );
  for (const ecdhCurve of ["X25519MLKEM768", "X25519"]) {
    const received: string[] = [];
    const server = createServer(
      { cert: ca, key: pem, ecdhCurve, minVersion: "TLSv1.3" },
      (req, res) => {
        req.setEncoding("utf8");
        let text = "";
        req.on("data", (chunk) => {
          text += chunk;
        });
        req.on("end", () => {
          received.push(text);
          res.end("ok");
        });
      },
    );
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
      const bound = server.address();
      if (!bound || typeof bound === "string")
        throw Error("missing fixture port");
      const url = "https://127.0.0.1:" + bound.port + "/auth/oauth/device";
      await expect(verifiedFetch()(url, post)).rejects.toThrow();
      expect(received).toEqual([]);
      if (ecdhCurve === "X25519MLKEM768") {
        expect(await (await send(url, post)).text()).toBe("ok");
        expect(received).toEqual(["scope=machine.pair"]);
      } else {
        await expect(send(url, post)).rejects.toThrow();
        expect(received).toEqual([]);
      }
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }
});
