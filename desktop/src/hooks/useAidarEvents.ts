import { useEffect, useRef, useState } from "react";
import { getSidecarConnection, type UIEvent } from "../api/client";

export interface UseAidarEventsOptions {
  initialSeq?: number;
  enabled?: boolean;
  onEvent: (event: UIEvent) => void;
}

export interface AidarEventsStatus {
  connected: boolean;
  lastSeq: number;
  reconnectAttempts: number;
}

export function useAidarEvents({
  initialSeq = 0,
  enabled = true,
  onEvent,
}: UseAidarEventsOptions): AidarEventsStatus {
  const [connected, setConnected] = useState(false);
  const [lastSeq, setLastSeq] = useState(initialSeq);
  const [reconnectAttempts, setReconnectAttempts] = useState(0);

  const lastSeqRef = useRef(initialSeq);
  const onEventRef = useRef(onEvent);
  onEventRef.current = onEvent;

  useEffect(() => {
    if (initialSeq > lastSeqRef.current) {
      lastSeqRef.current = initialSeq;
      setLastSeq(initialSeq);
    }
  }, [initialSeq]);

  useEffect(() => {
    if (!enabled) {
      setConnected(false);
      return;
    }

    let disposed = false;
    let activeSocket: WebSocket | null = null;
    let retryTimer: number | null = null;
    let attempt = 0;

    const connect = async () => {
      if (disposed) return;
      try {
        const conn = await getSidecarConnection();
        if (disposed) return;

        const url = new URL(conn.ws_url);
        url.searchParams.set("last_seq", String(lastSeqRef.current));
        if (conn.token) {
          url.searchParams.set("token", conn.token);
        }

        const ws = new WebSocket(url.toString());
        activeSocket = ws;

        ws.onopen = () => {
          if (disposed) {
            ws.close();
            return;
          }
          attempt = 0;
          setConnected(true);
          setReconnectAttempts(0);
        };

        ws.onmessage = (msg) => {
          try {
            const ev = JSON.parse(String(msg.data)) as UIEvent;
            if (typeof ev.seq === "number" && ev.seq > lastSeqRef.current) {
              lastSeqRef.current = ev.seq;
              setLastSeq(ev.seq);
            }
            onEventRef.current(ev);
          } catch {
            // Ignore malformed keepalive frames gracefully
          }
        };

        ws.onclose = () => {
          setConnected(false);
          activeSocket = null;
          if (disposed) return;
          attempt += 1;
          setReconnectAttempts(attempt);
          const delayMs = Math.min(10000, 500 * Math.pow(2, Math.min(attempt - 1, 5)));
          retryTimer = window.setTimeout(() => {
            void connect();
          }, delayMs);
        };

        ws.onerror = () => {
          ws.close();
        };
      } catch {
        if (disposed) return;
        attempt += 1;
        setReconnectAttempts(attempt);
        const delayMs = Math.min(10000, 500 * Math.pow(2, Math.min(attempt - 1, 5)));
        retryTimer = window.setTimeout(() => {
          void connect();
        }, delayMs);
      }
    };

    void connect();

    return () => {
      disposed = true;
      setConnected(false);
      if (retryTimer !== null) {
        window.clearTimeout(retryTimer);
      }
      if (activeSocket) {
        activeSocket.close();
      }
    };
  }, [enabled]);

  return { connected, lastSeq, reconnectAttempts };
}
