const express = require("express");
const path = require("path");
const fs = require("fs");
const { Transform, pipeline } = require("stream");
const readline = require("readline");

const app = express();
const PORT = process.env.PORT || 3000;
const API_KEY = process.env.API_KEY || "cambia-esta-clave-123";

// Carpeta donde se guarda el historial. En Railway, apunta a un Volume (ej: /data)
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
const FILE = path.join(DATA_DIR, "lecturas.jsonl");

// Cuántas lecturas se mantienen en memoria para los gráficos (60000 ~ 50 h a 3 s)
const MAX_MEM = parseInt(process.env.MAX_MEM || "60000", 10);
const GAP_ALERTA_MS = 15000; // lecturas de alerta separadas menos de esto = mismo evento

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

fs.mkdirSync(DATA_DIR, { recursive: true });

// ---------------- Estado ----------------
let ultimo = null;     // última lectura (para las tarjetas en vivo)
let ultimaHora = 0;
let mem = [];          // lecturas recientes {t,f,m,h,c,T,H}
let total = 0;         // total de lecturas guardadas en el archivo
let primera = null;    // fecha de la primera lectura
let salida = null;     // stream de escritura

function aVivo(r) {
  return {
    flama: !!r.f, mq2: r.m, humo: !!r.h, calentando: !!r.c, temp: r.T, hum: r.H,
  };
}

function recortar() {
  if (mem.length > MAX_MEM * 1.2) mem = mem.slice(-MAX_MEM);
}

async function cargar() {
  if (!fs.existsSync(FILE)) return;
  const rl = readline.createInterface({
    input: fs.createReadStream(FILE),
    crlfDelay: Infinity,
  });
  for await (const linea of rl) {
    if (!linea) continue;
    let r;
    try { r = JSON.parse(linea); } catch { continue; }
    if (!r || typeof r.t !== "number") continue;
    total++;
    if (primera === null) primera = r.t;
    mem.push(r);
    recortar();
  }
  if (mem.length > MAX_MEM) mem = mem.slice(-MAX_MEM);
  if (mem.length) {
    const r = mem[mem.length - 1];
    ultimo = aVivo(r);
    ultimaHora = r.t;
  }
  console.log("Historial cargado: " + total + " lecturas");
}

function guardar(r) {
  total++;
  if (primera === null) primera = r.t;
  mem.push(r);
  recortar();
  salida.write(JSON.stringify(r) + "\n");
}

// ---------------- Recepción desde el ESP8266 ----------------
app.post("/api/data", (req, res) => {
  if (req.headers["x-api-key"] !== API_KEY) {
    return res.status(401).json({ error: "clave incorrecta" });
  }
  const b = req.body || {};
  const num = (v, dec) => (typeof v === "number" && Number.isFinite(v) ? +v.toFixed(dec) : null);
  const r = {
    t: Date.now(),
    f: b.flama ? 1 : 0,
    m: num(b.mq2, 0),
    h: b.humo ? 1 : 0,
    c: b.calentando ? 1 : 0,
    T: num(b.temp, 1),
    H: num(b.hum, 1),
  };
  ultimo = aVivo(r);
  ultimaHora = r.t;
  guardar(r);
  res.json({ ok: true });
});

// ---------------- Datos en vivo ----------------
app.get("/api/data", (req, res) => {
  res.set("Cache-Control", "no-store");
  res.json({
    datos: ultimo,
    hace_ms: ultimo ? Date.now() - ultimaHora : null,
  });
});

// ---------------- Utilidades de análisis ----------------
function eventos(lista) {
  const ev = [];
  let cur = null;
  for (const r of lista) {
    if (r.f || r.h) {
      if (cur && r.t - cur.fin <= GAP_ALERTA_MS) {
        cur.fin = r.t;
        cur.flama = cur.flama || !!r.f;
        cur.humo = cur.humo || !!r.h;
        cur.mq2Max = Math.max(cur.mq2Max, r.m || 0);
      } else {
        cur = { inicio: r.t, fin: r.t, flama: !!r.f, humo: !!r.h, mq2Max: r.m || 0 };
        ev.push(cur);
      }
    }
  }
  return ev;
}

function estadisticas(datos) {
  let tMin = null, tMax = null, tSum = 0, tN = 0, hSum = 0, hN = 0, mMax = null;
  for (const r of datos) {
    if (r.T !== null) {
      tMin = tMin === null ? r.T : Math.min(tMin, r.T);
      tMax = tMax === null ? r.T : Math.max(tMax, r.T);
      tSum += r.T; tN++;
    }
    if (r.H !== null) { hSum += r.H; hN++; }
    if (r.m !== null) mMax = mMax === null ? r.m : Math.max(mMax, r.m);
  }
  return {
    lecturas: datos.length,
    tempMin: tMin,
    tempMax: tMax,
    tempProm: tN ? +(tSum / tN).toFixed(1) : null,
    humProm: hN ? +(hSum / hN).toFixed(1) : null,
    mq2Max: mMax,
    alertas: eventos(datos).length,
  };
}

// Reduce los datos a ~max puntos promediando por intervalos de tiempo
function reducir(datos, desde, hasta, max) {
  if (datos.length <= max) {
    return {
      paso: 3000,
      puntos: datos.map((r) => ({ t: r.t, T: r.T, H: r.H, m: r.m, f: r.f, h: r.h })),
    };
  }
  const ancho = Math.max(1, (hasta - desde) / max);
  const out = [];
  let idx = -1, a = null;
  const cerrar = () => {
    if (!a) return;
    out.push({
      t: Math.round(a.tSum / a.n),
      T: a.tmpN ? +(a.tmp / a.tmpN).toFixed(1) : null,
      H: a.humN ? +(a.hum / a.humN).toFixed(1) : null,
      m: a.mq,
      f: a.fl,
      h: a.hu,
    });
  };
  for (const r of datos) {
    const i = Math.floor((r.t - desde) / ancho);
    if (i !== idx) {
      cerrar();
      idx = i;
      a = { n: 0, tSum: 0, tmp: 0, tmpN: 0, hum: 0, humN: 0, mq: null, fl: 0, hu: 0 };
    }
    a.n++; a.tSum += r.t;
    if (r.T !== null) { a.tmp += r.T; a.tmpN++; }
    if (r.H !== null) { a.hum += r.H; a.humN++; }
    if (r.m !== null) a.mq = a.mq === null ? r.m : Math.max(a.mq, r.m);
    if (r.f) a.fl = 1;
    if (r.h) a.hu = 1;
  }
  cerrar();
  return { paso: ancho, puntos: out };
}

// ---------------- Historial para el dashboard ----------------
const RANGOS = { "15m": 15 * 60e3, "1h": 3600e3, "6h": 6 * 3600e3, "24h": 24 * 3600e3, todo: Infinity };

app.get("/api/history", (req, res) => {
  res.set("Cache-Control", "no-store");
  const clave = RANGOS[req.query.range] !== undefined ? req.query.range : "1h";
  const ahora = Date.now();
  const desde = clave === "todo" ? (mem.length ? mem[0].t : ahora) : ahora - RANGOS[clave];
  const datos = mem.filter((r) => r.t >= desde);
  const red = reducir(datos, desde, ahora, 300);
  res.json({
    rango: clave,
    desde,
    hasta: ahora,
    paso_ms: red.paso,
    puntos: red.puntos,
    stats: estadisticas(datos),
    total,
    primera,
    en_memoria: mem.length,
  });
});

app.get("/api/alerts", (req, res) => {
  res.set("Cache-Control", "no-store");
  res.json(eventos(mem).slice(-20).reverse());
});

// ---------------- Descarga de todas las lecturas ----------------
const dos = (n) => String(n).padStart(2, "0");

app.get("/api/download.csv", (req, res) => {
  const excel = req.query.fmt === "excel";       // ; como separador y , como decimal
  const sep = excel ? ";" : ",";
  let tz = parseInt(req.query.tz, 10);            // minutos (getTimezoneOffset del navegador)
  if (!Number.isFinite(tz) || Math.abs(tz) > 900) tz = 0;

  const num = (v) => (v === null || v === undefined ? "" : excel ? String(v).replace(".", ",") : String(v));

  const convertir = (linea) => {
    if (!linea) return "";
    let r;
    try { r = JSON.parse(linea); } catch { return ""; }
    if (!r || typeof r.t !== "number") return "";
    const l = new Date(r.t - tz * 60000);
    const local =
      l.getUTCFullYear() + "-" + dos(l.getUTCMonth() + 1) + "-" + dos(l.getUTCDate()) + " " +
      dos(l.getUTCHours()) + ":" + dos(l.getUTCMinutes()) + ":" + dos(l.getUTCSeconds());
    return [
      local, new Date(r.t).toISOString(), r.t,
      r.f, num(r.m), r.h, r.c, num(r.T), num(r.H),
    ].join(sep) + "\n";
  };

  const cabecera = [
    "fecha_hora_local", "fecha_hora_utc", "epoch_ms", "flama", "mq2",
    "humo", "mq2_calentando", "temperatura_c", "humedad_pct",
  ].join(sep) + "\n";

  res.setHeader("Content-Type", "text/csv; charset=utf-8");
  res.setHeader(
    "Content-Disposition",
    'attachment; filename="sensores_' + new Date().toISOString().slice(0, 10) + '.csv"'
  );

  if (!fs.existsSync(FILE)) return res.end(cabecera);
  res.write(cabecera);

  let resto = "";
  const aCsv = new Transform({
    transform(chunk, _enc, cb) {
      resto += chunk.toString("utf8");
      const lineas = resto.split("\n");
      resto = lineas.pop();
      let out = "";
      for (const l of lineas) out += convertir(l);
      cb(null, out);
    },
    flush(cb) {
      cb(null, convertir(resto));
    },
  });
  pipeline(fs.createReadStream(FILE), aCsv, res, (err) => {
    if (err) console.error("Error en descarga:", err.message);
  });
});

// ---------------- Inicio ----------------
cargar()
  .catch((e) => console.error("No se pudo cargar el historial:", e.message))
  .then(() => {
    salida = fs.createWriteStream(FILE, { flags: "a" });
    salida.on("error", (e) => console.error("Error escribiendo historial:", e.message));
    app.listen(PORT, "0.0.0.0", () => {
      console.log("Servidor listo en el puerto " + PORT);
    });
  });
