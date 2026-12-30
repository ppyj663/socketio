///|
let index_html : String =
  #|<!DOCTYPE html>
  #|<html lang="en">
  #|<head>
  #|  <meta charset="UTF-8" />
  #|  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  #|  <title>ppyj663/socketio — MoonBit Live Chat Demo</title>
  #|  <style>
  #|    :root { --bg:#0f172a; --card:#1e293b; --muted:#94a3b8; --text:#f8fafc; --accent:#38bdf8; --ok:#22c55e; --warn:#f59e0b; --border:#334155; }
  #|    * { box-sizing: border-box; margin: 0; padding: 0; }
  #|    body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); min-height: 100vh; display: flex; justify-content: center; padding: 24px 12px; }
  #|    .app { width: 100%; max-width: 760px; background: var(--card); border: 1px solid var(--border); border-radius: 14px; display: flex; flex-direction: column; overflow: hidden; box-shadow: 0 20px 50px rgba(0,0,0,.35); }
  #|    header { padding: 16px 20px; border-bottom: 1px solid var(--border); display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; }
  #|    h1 { font-size: 18px; font-weight: 700; display: flex; align-items: center; gap: 8px; }
  #|    .badges { display: flex; flex-wrap: wrap; gap: 8px; font-size: 12px; }
  #|    .badge { padding: 4px 10px; border-radius: 999px; background: #0f172a; border: 1px solid var(--border); color: var(--muted); }
  #|    .badge.ok { color: var(--ok); border-color: rgba(34,197,94,.4); }
  #|    .badge.accent { color: var(--accent); border-color: rgba(56,189,248,.4); }
  #|    .toolbar { padding: 12px 20px; border-bottom: 1px solid var(--border); display: flex; flex-wrap: wrap; gap: 10px; align-items: center; background: rgba(15,23,42,.35); }
  #|    .toolbar input { background: #0f172a; border: 1px solid var(--border); color: var(--text); padding: 6px 10px; border-radius: 8px; width: 140px; font-size: 13px; }
  #|    .rooms { display: flex; gap: 6px; flex-wrap: wrap; }
  #|    .room-btn { background: #0f172a; color: var(--muted); border: 1px solid var(--border); padding: 5px 12px; border-radius: 8px; cursor: pointer; font-size: 13px; }
  #|    .room-btn.active { background: var(--accent); color: #0f172a; border-color: var(--accent); font-weight: 600; }
  #|    .log { flex: 1; min-height: 320px; max-height: 460px; overflow-y: auto; padding: 16px 20px; display: flex; flex-direction: column; gap: 10px; }
  #|    .msg { padding: 10px 12px; border-radius: 10px; background: #0f172a; border: 1px solid var(--border); font-size: 14px; line-height: 1.45; }
  #|    .msg.sys { background: transparent; border-style: dashed; color: var(--muted); font-size: 12px; padding: 6px 10px; }
  #|    .meta { display: flex; justify-content: space-between; font-size: 11px; color: var(--muted); margin-bottom: 4px; }
  #|    .author { color: var(--accent); font-weight: 600; }
  #|    form { padding: 14px 20px; border-top: 1px solid var(--border); display: flex; gap: 10px; }
  #|    form input { flex: 1; background: #0f172a; border: 1px solid var(--border); color: var(--text); padding: 10px 14px; border-radius: 10px; font-size: 14px; }
  #|    form button { background: var(--accent); color: #0f172a; border: none; padding: 10px 18px; border-radius: 10px; font-weight: 700; cursor: pointer; }
  #|    form button:disabled { opacity: .5; cursor: not-allowed; }
  #|  </style>
  #|</head>
  #|<body>
  #|  <div class="app">
  #|    <header>
  #|      <h1>MoonBit Socket.IO Live Chat</h1>
  #|      <div class="badges">
  #|        <span id="status" class="badge">Connecting...</span>
  #|        <span id="transport" class="badge accent">transport: -</span>
  #|        <span id="online" class="badge">online: 0</span>
  #|        <span id="sid" class="badge">id: -</span>
  #|      </div>
  #|    </header>
  #|    <div class="toolbar">
  #|      <input id="nick" value="Guest" placeholder="Nickname" />
  #|      <div class="rooms">
  #|        <button type="button" class="room-btn active" data-room="global">#global</button>
  #|        <button type="button" class="room-btn" data-room="lobby">#lobby</button>
  #|        <button type="button" class="room-btn" data-room="moonbit">#moonbit</button>
  #|      </div>
  #|    </div>
  #|    <div id="log" class="log"></div>
  #|    <form id="form">
  #|      <input id="input" autocomplete="off" placeholder="Type a message (open 2 tabs to see live broadcast + ack)..." />
  #|      <button id="send" type="submit">Send</button>
  #|    </form>
  #|  </div>
  #|  <script src="https://cdn.socket.io/4.8.1/socket.io.min.js"></script>
  #|  <script>
  #|    const $ = (id) => document.getElementById(id);
  #|    const logEl = $("log"), statusEl = $("status"), transportEl = $("transport"), onlineEl = $("online"), sidEl = $("sid");
  #|    const nickEl = $("nick"), inputEl = $("input"), formEl = $("form");
  #|    nickEl.value = "User-" + Math.floor(100 + Math.random() * 900);
  #|    let currentRoom = "global";
  #|
  #|    function addMsg(author, text, sys) {
  #|      const div = document.createElement("div");
  #|      div.className = sys ? "msg sys" : "msg";
  #|      if (sys) {
  #|        div.textContent = `[${new Date().toLocaleTimeString()}] ${text}`;
  #|      } else {
  #|        const meta = document.createElement("div");
  #|        meta.className = "meta";
  #|        meta.innerHTML = `<span class="author"></span><span>${new Date().toLocaleTimeString()}</span>`;
  #|        meta.querySelector(".author").textContent = author;
  #|        const body = document.createElement("div");
  #|        body.textContent = text;
  #|        div.append(meta, body);
  #|      }
  #|      logEl.appendChild(div);
  #|      logEl.scrollTop = logEl.scrollHeight;
  #|    }
  #|
  #|    function createFallbackClient() {
  #|      const handlers = {}, acks = {}; let ackId = 0, socketId = "";
  #|      const proto = location.protocol === "https:" ? "wss:" : "ws:";
  #|      const ws = new WebSocket(`${proto}//${location.host}/socket.io/?EIO=4&transport=websocket`);
  #|      const fire = (ev, ...args) => (handlers[ev] || []).forEach((fn) => fn(...args));
  #|      ws.onmessage = (e) => {
  #|        const s = e.data;
  #|        if (s === "2") { ws.send("3"); return; }
  #|        if (s.startsWith("0")) { ws.send("40"); return; }
  #|        if (s.startsWith("40")) {
  #|          try { socketId = JSON.parse(s.slice(2)).sid || ""; } catch {}
  #|          client.id = socketId;
  #|          fire("connect");
  #|          return;
  #|        }
  #|        if (s.startsWith("42")) {
  #|          const arr = JSON.parse(s.slice(2));
  #|          fire(arr[0], ...arr.slice(1));
  #|        } else if (s.startsWith("43")) {
  #|          const m = s.slice(2).match(/^(\d+)(.*)$/);
  #|          if (m && acks[m[1]]) { const fn = acks[m[1]]; delete acks[m[1]]; fn(...JSON.parse(m[2])); }
  #|        }
  #|      };
  #|      ws.onclose = () => fire("disconnect", "transport close");
  #|      const client = {
  #|        id: "",
  #|        io: { engine: { transport: { name: "websocket (built-in)" }, on() {} } },
  #|        on(ev, fn) { (handlers[ev] ||= []).push(fn); },
  #|        emit(ev, ...args) {
  #|          const last = args[args.length - 1];
  #|          if (typeof last === "function") {
  #|            const id = ackId++; acks[id] = last;
  #|            ws.send("42" + id + JSON.stringify([ev, ...args.slice(0, -1)]));
  #|          } else {
  #|            ws.send("42" + JSON.stringify([ev, ...args]));
  #|          }
  #|        }
  #|      };
  #|      return client;
  #|    }
  #|
  #|    const usingOfficial = typeof window.io === "function";
  #|    const socket = usingOfficial ? window.io() : createFallbackClient();
  #|    addMsg("", usingOfficial ? "Loaded official socket.io-client v4.8.1" : "CDN offline — using built-in Engine.IO v4 WebSocket client", true);
  #|
  #|    socket.on("connect", () => {
  #|      statusEl.textContent = "Connected";
  #|      statusEl.className = "badge ok";
  #|      sidEl.textContent = "id: " + socket.id;
  #|      const eng = socket.io && socket.io.engine;
  #|      if (eng) {
  #|        transportEl.textContent = "transport: " + eng.transport.name;
  #|        eng.on("upgrade", (t) => {
  #|          transportEl.textContent = "transport: " + t.name + " (upgraded)";
  #|          addMsg("", "Engine.IO upgraded transport to " + t.name, true);
  #|        });
  #|      }
  #|      addMsg("", "Connected to MoonBit Socket.IO server", true);
  #|    });
  #|
  #|    socket.on("disconnect", (reason) => {
  #|      statusEl.textContent = "Disconnected";
  #|      statusEl.className = "badge";
  #|      addMsg("", "Disconnected: " + reason, true);
  #|    });
  #|
  #|    socket.on("online", (count) => { onlineEl.textContent = "online: " + count; });
  #|
  #|    socket.on("chat", (payload) => {
  #|      if (payload && typeof payload === "object") {
  #|        addMsg(payload.user || "peer", payload.text || JSON.stringify(payload), false);
  #|      } else {
  #|        addMsg("global", String(payload), false);
  #|      }
  #|    });
  #|
  #|    socket.on("room_chat", (payload) => {
  #|      const tag = payload && payload.room ? `#${payload.room} · ${payload.user || "peer"}` : "room";
  #|      addMsg(tag, payload && payload.text ? payload.text : String(payload), false);
  #|    });
  #|
  #|    document.querySelectorAll(".room-btn").forEach((btn) => {
  #|      btn.addEventListener("click", () => {
  #|        document.querySelectorAll(".room-btn").forEach((b) => b.classList.remove("active"));
  #|        btn.classList.add("active");
  #|        currentRoom = btn.dataset.room;
  #|        if (currentRoom === "global") {
  #|          addMsg("", "Switched to #global broadcast", true);
  #|        } else {
  #|          socket.emit("join", currentRoom, (ack) => addMsg("", `Joined #${currentRoom} (ack: ${ack})`, true));
  #|        }
  #|      });
  #|    });
  #|
  #|    formEl.addEventListener("submit", (e) => {
  #|      e.preventDefault();
  #|      const text = inputEl.value.trim();
  #|      if (!text) return;
  #|      const user = nickEl.value.trim() || "Guest";
  #|      const t0 = performance.now();
  #|      if (currentRoom === "global") {
  #|        socket.emit("chat", { user, text }, (ack) => {
  #|          const ms = Math.round(performance.now() - t0);
  #|          addMsg("", `ack: ${ack} (${ms} ms)`, true);
  #|        });
  #|      } else {
  #|        socket.emit("room_chat", currentRoom, { user, room: currentRoom, text }, (ack) => {
  #|          const ms = Math.round(performance.now() - t0);
  #|          addMsg("", `#${currentRoom} ack: ${ack} (${ms} ms)`, true);
  #|        });
  #|      }
  #|      inputEl.value = "";
  #|    });
  #|  </script>
  #|</body>
  #|</html>
