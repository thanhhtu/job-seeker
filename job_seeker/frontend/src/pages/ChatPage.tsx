import { useCallback, useEffect, useRef, useState } from "react";
import { useNavigate, useParams } from "react-router-dom";
import { toast } from "react-hot-toast";
import { Plus } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { ChatArea } from "@/components/ChatArea";
import { Spinner } from "@/components/common";
import { Sidebar } from "@/components/Sidebar";
import {
  ApiError,
  AuthResponse,
  deleteAllSessions,
  deleteSession,
  getSessionMessages,
  listSessions,
  sendMessage,
  updateSessionTitle,
} from "@/api";
import { useAuth } from "@/hooks/useAuth";
import { SavedJobsProvider } from "@/hooks/useSavedJobs";
import { ChatMessage } from "@/types/chat";
import { SessionSummary } from "@/types/session";
import {
  clearGuestSessionId,
  getGuestId,
  getGuestSessionId,
  setGuestSessionId as persistGuestSessionId,
} from "@/utils/ids";
import { colors } from "@/theme/colors";

export function ChatPage() {
  const { accessToken, user, isBootstrapping, login, logout, getValidAccessToken } = useAuth();
  const { sessionId: urlSessionId } = useParams<{ sessionId?: string }>();
  const navigate = useNavigate();
  const currentSessionId = urlSessionId ?? null;

  const [guestSessionId, setGuestSessionIdState] = useState<string | null>(() => getGuestSessionId());
  
  const guestSessionIdRef = useRef<string | null>(getGuestSessionId());

  const setGuestSessionId = useCallback((sessionId: string | null) => {
    guestSessionIdRef.current = sessionId;
    setGuestSessionIdState(sessionId);
    if (sessionId) {
      persistGuestSessionId(sessionId);
    } else {
      clearGuestSessionId();
    }
  }, []);

  const activeChatSessionId = accessToken ? currentSessionId : guestSessionId;

  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [loadingSessions, setLoadingSessions] = useState(false);
  const [messages, setMessages] = useState<ChatMessage[]>([]);
  const [loadedSessionId, setLoadedSessionId] = useState<string | null>(null);
  const [input, setInput] = useState("");
  const [isSending, setIsSending] = useState(false);
  const [menuOpen, setMenuOpen] = useState(false);
  const ignoreInputChange = useRef(false);
  const skipNextHistoryFetch = useRef(false);

  const handleInputChange = useCallback((value: string) => {
    if (ignoreInputChange.current) {
      return;
    }
    setInput(value);
  }, []);

  const fetchSessions = useCallback(async () => {
    if (!accessToken) {
      setSessions([]);
      return;
    }
    setLoadingSessions(true);
    try {
      const data = await listSessions();
      setSessions(data);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        logout();
        return;
      }
      if (err instanceof ApiError) {
        toast.error(err.message);
      }
    } finally {
      setLoadingSessions(false);
    }
  }, [accessToken, logout]);

  useEffect(() => {
    if (!isBootstrapping) {
      void fetchSessions();
    }
  }, [fetchSessions, isBootstrapping]);

  useEffect(() => {
    if (isBootstrapping) {
      return;
    }

    if (!accessToken) {
      if (urlSessionId) {
        navigate("/chat", { replace: true });
      }
      setMessages([]);
      return;
    }

    if (!urlSessionId) {
      setMessages([]);
      setLoadedSessionId(null);
      return;
    }

    if (skipNextHistoryFetch.current) {
      skipNextHistoryFetch.current = false;
      setLoadedSessionId(urlSessionId);
      return;
    }

    setLoadedSessionId(null);
    let cancelled = false;
    void (async () => {
      try {
        const msgs = await getSessionMessages(urlSessionId);
        if (!cancelled) {
          setMessages(msgs);
          setLoadedSessionId(urlSessionId);
        }
      } catch (err) {
        if (cancelled) {
          return;
        }
        if (err instanceof ApiError && err.status === 401) {
          logout();
          return;
        }
        if (err instanceof ApiError && (err.status === 404 || err.status === 403)) {
          toast.error(err.message);
          setMessages([]);
          navigate("/chat", { replace: true });
          return;
        }
        if (err instanceof ApiError) {
          toast.error(err.message);
        }
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [urlSessionId, accessToken, isBootstrapping, logout, navigate]);

  const handleRenameSession = async (sessionId: string, title: string) => {
    try {
      const updated = await updateSessionTitle(sessionId, title);
      setSessions((prev) =>
        prev.map((s) => (s.session_id === sessionId ? { ...s, title: updated.title } : s))
      );
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        logout();
        return;
      }
      if (err instanceof ApiError) {
        toast.error(err.message);
      }
    }
  };

  const handleDeleteSession = async (sessionId: string) => {
    try {
      await deleteSession(sessionId);
      setSessions((prev) => prev.filter((s) => s.session_id !== sessionId));
      if (currentSessionId === sessionId) {
        navigate("/chat");
      }
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        logout();
        return;
      }
      if (err instanceof ApiError) {
        toast.error(err.message);
      }
    }
  };

  const handleDeleteAllSessions = async () => {
    try {
      await deleteAllSessions();
      setSessions([]);
      setMessages([]);
      navigate("/chat");
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        logout();
        return;
      }
      if (err instanceof ApiError) {
        toast.error(err.message);
      }
    }
  };

  const handleSelectSession = (id: string) => {
    if (!accessToken) {
      return;
    }
    navigate(`/chat/${id}`);
  };

  const handleSend = async (text: string) => {
    if (!text || isSending) {
      return;
    }

    ignoreInputChange.current = true;
    setInput("");
    setIsSending(true);
    queueMicrotask(() => {
      ignoreInputChange.current = false;
    });

    const optimistic: ChatMessage = { role: "user", content: text };
    setMessages((prev) => [...prev, optimistic]);

    try {
      const sessionKnownForUser =
        urlSessionId != null && sessions.some((s) => s.session_id === urlSessionId);
      const activeSessionId = accessToken
        ? urlSessionId && (loadedSessionId === urlSessionId || sessionKnownForUser)
          ? urlSessionId
          : null
        : guestSessionIdRef.current;

      const data = await sendMessage({
        message: text,
        sessionId: activeSessionId,
        ...(accessToken ? {} : { token: null, guestId: getGuestId() }),
      });
      setMessages((prev) => [
        ...prev.slice(0, -1),
        optimistic,
        { role: "assistant", content: data.assistant_message, data: data.data },
      ]);
      if (accessToken) {
        if (data.session_id !== currentSessionId) {
          skipNextHistoryFetch.current = true;
          navigate(`/chat/${data.session_id}`, { replace: true });
        }
        void fetchSessions();
      } else if (data.session_id !== guestSessionIdRef.current) {
        setGuestSessionId(data.session_id);
      }
    } catch (err) {
      setMessages((prev) => prev.slice(0, -1));
      setInput(text);
      if (err instanceof ApiError && err.status === 401) {
        logout();
        return;
      }
      if (!accessToken && err instanceof ApiError && (err.status === 403 || err.status === 404)) {
        setGuestSessionId(null);
      }
      if (err instanceof ApiError) {
        toast.error(err.message);
      }
    } finally {
      setIsSending(false);
    }
  };

  const handleLogin = (data: AuthResponse) => {
    setMessages([]);
    setInput("");
    login(data);
    navigate("/chat");
  };

  const handleLogout = () => {
    logout();
    setSessions([]);
    setMessages([]);
    navigate("/chat");
  };

  const handleNewChat = () => {
    if (!accessToken) {
      
      setGuestSessionId(null);
      setMessages([]);
    }
    navigate("/chat");
  };

  if (isBootstrapping) {
    return (
      <div
        className={`flex h-full w-full flex-col items-center justify-center gap-3 ${colors.page.shellBg}`}
      >
        <Spinner size="md" colorVariant="muted" aria-label="Đang tải" />
        <p className={`inline-flex items-baseline ${colors.neutral.text500}`}>
          <span>Đang tải</span>
          <span className="inline-flex w-[1.1em] justify-start" aria-hidden>
            <style>{`
              @keyframes loading-ellipsis {
                0%, 60%, 100% { opacity: 0.2; }
                30% { opacity: 1; }
              }
            `}</style>
            {[0, 0.2, 0.4].map((delay) => (
              <span
                key={delay}
                style={{
                  animation: `loading-ellipsis 1.2s ${delay}s infinite ease-in-out`,
                }}
              >
                .
              </span>
            ))}
          </span>
        </p>
      </div>
    );
  }

  return (
    <SavedJobsProvider
      enabled={Boolean(accessToken)}
      getToken={getValidAccessToken}
      onUnauthorized={logout}
    >
    <AppShell
      menuOpen={menuOpen}
      onMenuOpenChange={setMenuOpen}
      headerAction={
        <>
          {!accessToken && (
            <button
              type="button"
              onClick={() => setMenuOpen(true)}
              className={`h-[44px] px-3 text-[14px] font-semibold cursor-pointer ${colors.primary.text}`}
            >
              Đăng nhập
            </button>
          )}
          <button
            type="button"
            onClick={handleNewChat}
            aria-label="Đoạn chat mới"
            className={`w-[44px] h-[44px] flex items-center justify-center cursor-pointer ${colors.neutral.text700}`}
          >
            <Plus className="w-[22px] h-[22px]" />
          </button>
        </>
      }
      sidebar={
        <Sidebar
          token={accessToken}
          user={user}
          sessions={sessions}
          currentSessionId={activeChatSessionId}
          loadingSessions={loadingSessions}
          onLogin={(data) => {
            setMenuOpen(false);
            handleLogin(data);
          }}
          onLogout={() => {
            setMenuOpen(false);
            handleLogout();
          }}
          onRefreshSessions={() => void fetchSessions()}
          onSelectSession={(id) => {
            setMenuOpen(false);
            handleSelectSession(id);
          }}
          onRenameSession={handleRenameSession}
          onDeleteSession={handleDeleteSession}
          onDeleteAllSessions={handleDeleteAllSessions}
          onNewChat={() => {
            setMenuOpen(false);
            handleNewChat();
          }}
        />
      }
    >
      <ChatArea
        messages={messages}
        sessionId={activeChatSessionId}
        input={input}
        isSending={isSending}
        onInputChange={handleInputChange}
        onSend={handleSend}
      />
    </AppShell>
    </SavedJobsProvider>
  );
}
