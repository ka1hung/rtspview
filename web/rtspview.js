// rtspview.js — 瀏覽器端 WebRTC 觀看用戶端（搭配 Go 套件 rtspview 的 Serve）。
//
// 用法：
//   const view = RtspView.connect({
//     video: document.getElementById('video'),  // <video autoplay muted playsinline>
//     wsURL: 'wss://host/rtspview/ws?src=cam1&mode=live',
//     iceURL: '/rtspview/ice',   // 選用：回傳 { iceServers: [...] }
//     // 或直接給 iceServers: [{ urls: 'stun:...' }]
//     onStatus: (text) => { ... },  // 選用：狀態文字（空字串＝已播放）
//   });
//   // 結束：view.close();
//
// 特性：自動重連（連線中斷／ICE 失敗時）、ICE 收集逾時上限（內網秒開）。
(function (global) {
  'use strict';

  function iceGatheringComplete(pc, timeoutMs) {
    if (pc.iceGatheringState === 'complete') return Promise.resolve();
    return new Promise((resolve) => {
      const done = () => {
        pc.removeEventListener('icegatheringstatechange', check);
        clearTimeout(timer);
        resolve();
      };
      const check = () => { if (pc.iceGatheringState === 'complete') done(); };
      const timer = setTimeout(done, timeoutMs || 2000);
      pc.addEventListener('icegatheringstatechange', check);
    });
  }

  async function loadIce(opts) {
    if (Array.isArray(opts.iceServers)) return opts.iceServers;
    if (opts.iceURL) {
      try {
        const r = await fetch(opts.iceURL);
        if (r.ok) return (await r.json()).iceServers || [];
      } catch (e) { /* 純內網無 ICE 端點：忽略，用 host 候選 */ }
    }
    return [];
  }

  function connect(opts) {
    const video = opts.video;
    const status = opts.onStatus || function () {};
    const reconnectMs = opts.reconnectMs || 2000;
    let pc = null, ws = null, closed = false, timer = null;

    function cleanup() {
      try { if (ws) ws.close(); } catch (e) {}
      try { if (pc) pc.close(); } catch (e) {}
      // 清掉舊 MediaStream：重連時若沿用同一 video 只換 srcObject，解碼器/播放
      // 時鐘會殘留，造成回放開頭回跳；置空可重置為乾淨狀態。
      try { video.srcObject = null; } catch (e) {}
      ws = null; pc = null;
    }

    function reconnect() {
      if (closed || timer) return;
      cleanup();
      status('重新連線中…');
      timer = setTimeout(() => { timer = null; start(); }, reconnectMs);
    }

    async function start() {
      if (closed) return;
      status('連線中…');
      const iceServers = await loadIce(opts);
      if (closed) return;

      pc = new RTCPeerConnection({ iceServers });
      pc.addTransceiver('video', { direction: 'recvonly' });
      pc.ontrack = (e) => {
        video.srcObject = e.streams[0];
        video.play().catch(() => {});
      };
      pc.oniceconnectionstatechange = () => {
        if (['disconnected', 'failed'].includes(pc.iceConnectionState)) reconnect();
      };

      ws = new WebSocket(opts.wsURL);
      ws.onmessage = async (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'answer') {
          await pc.setRemoteDescription({ type: 'answer', sdp: msg.sdp });
        } else if (msg.type === 'error') {
          status('錯誤：' + msg.error);
        }
      };
      ws.onopen = async () => {
        const offer = await pc.createOffer();
        await pc.setLocalDescription(offer);
        await iceGatheringComplete(pc, opts.iceGatherMs);
        if (ws && ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: 'offer', sdp: pc.localDescription.sdp }));
        }
      };
      ws.onclose = () => { if (!closed) reconnect(); };
    }

    video.addEventListener('playing', () => status(''));

    start();

    return {
      close() {
        closed = true;
        if (timer) { clearTimeout(timer); timer = null; }
        cleanup();
      },
    };
  }

  global.RtspView = { connect };
})(typeof window !== 'undefined' ? window : this);
