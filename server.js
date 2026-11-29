const express = require("express");
const path = require("path");

const app = express();
const PORT = process.env.PORT || 3000;
const API_KEY = process.env.API_KEY || "cambia-esta-clave-123";

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

let ultimo = null;        // última lectura recibida
let ultimaHora = 0;       // momento (ms) en que llegó

// El ESP8266 envía aquí sus datos
app.post("/api/data", (req, res) => {
  if (req.headers["x-api-key"] !== API_KEY) {
    return res.status(401).json({ error: "clave incorrecta" });
  }
  const b = req.body || {};
  ultimo = {
    flama: !!b.flama,
    mq2: Number.isFinite(b.mq2) ? b.mq2 : null,
    humo: !!b.humo,
    calentando: !!b.calentando,
    temp: typeof b.temp === "number" ? b.temp : null,
    hum: typeof b.hum === "number" ? b.hum : null,
  };
  ultimaHora = Date.now();
  res.json({ ok: true });
});

// La página web consulta aquí
app.get("/api/data", (req, res) => {
  res.set("Cache-Control", "no-store");
  res.json({
    datos: ultimo,
    hace_ms: ultimo ? Date.now() - ultimaHora : null,
  });
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("Servidor listo en el puerto " + PORT);
});
