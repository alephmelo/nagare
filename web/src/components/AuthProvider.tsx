"use client";

import React, { createContext, useCallback, useContext, useEffect, useState } from "react";
import {
  Box,
  Button,
  Card,
  Center,
  Group,
  Loader,
  PasswordInput,
  Stack,
  Text,
  Title,
} from "@mantine/core";
import { IconActivity, IconLock } from "@tabler/icons-react";
import { registerUnauthorizedHandler, setAPIKey } from "../lib/apiFetch";

interface AuthContextValue {
  hasAPIKey: boolean;
  clearApiKey: () => void;
}

const AuthContext = createContext<AuthContextValue>({
  hasAPIKey: false,
  clearApiKey: () => {},
});

export function useAuthContext() {
  return useContext(AuthContext);
}

type AuthState = "checking" | "open" | "authenticated" | "unauthenticated" | "offline";

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [status, setStatus] = useState<AuthState>("checking");
  const [probe, setProbe] = useState(0);

  const clearApiKey = useCallback(() => {
    setAPIKey(null);
    setStatus("unauthenticated");
  }, []);

  useEffect(() => {
    const unregister = registerUnauthorizedHandler(clearApiKey);
    return () => {
      unregister();
      setAPIKey(null);
    };
  }, [clearApiKey]);

  useEffect(() => {
    // Remove credentials left in persistent storage by earlier versions.
    try {
      localStorage.removeItem("nagare_api_key");
    } catch {
      // Storage may be disabled in the browser.
    }

    const controller = new AbortController();
    async function check() {
      try {
        const response = await fetch("/api/stats", { signal: controller.signal });
        if (controller.signal.aborted) return;
        setStatus(response.ok ? "open" : response.status === 401 ? "unauthenticated" : "offline");
      } catch {
        if (!controller.signal.aborted) setStatus("offline");
      }
    }
    void check();
    return () => controller.abort();
  }, [probe]);

  const authenticate = (key: string) => {
    setAPIKey(key);
    setStatus("authenticated");
  };

  if (status === "checking") {
    return (
      <Center h="100vh">
        <Loader aria-label="Connecting to Nagare" color="cyan" />
      </Center>
    );
  }

  if (status === "offline") {
    return (
      <Center h="100vh">
        <Stack align="center">
          <Text role="status">Could not reach the Nagare API.</Text>
          <Button
            onClick={() => {
              setStatus("checking");
              setProbe((attempt) => attempt + 1);
            }}
          >
            Retry
          </Button>
        </Stack>
      </Center>
    );
  }

  if (status === "unauthenticated") return <LoginScreen onAuthenticated={authenticate} />;

  return (
    <AuthContext.Provider value={{ hasAPIKey: status === "authenticated", clearApiKey }}>
      {children}
    </AuthContext.Provider>
  );
}

interface LoginScreenProps {
  onAuthenticated: (key: string) => void;
}

function LoginScreen({ onAuthenticated }: LoginScreenProps) {
  const [value, setValue] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!value.trim()) {
      setError("API key is required.");
      return;
    }
    setLoading(true);
    setError(null);

    try {
      const res = await fetch("/api/stats", {
        headers: { Authorization: `Bearer ${value.trim()}` },
      });

      if (res.ok) {
        onAuthenticated(value.trim());
      } else if (res.status === 401) {
        setError("Invalid API key. Please try again.");
      } else {
        setError(`Unexpected response: ${res.status}`);
      }
    } catch {
      setError("Could not reach the server. Check your connection.");
    } finally {
      setLoading(false);
    }
  };

  return (
    <Center h="100vh" bg="var(--mantine-color-body)">
      <Box w={420} px="md">
        <Stack align="center" mb="xl" gap="xs">
          <Group gap="xs">
            <IconActivity size={32} color="var(--mantine-color-cyan-filled)" />
            <Title order={2} fw={700} c="cyan">
              Nagare
            </Title>
          </Group>
          <Text c="dimmed" size="sm" ta="center">
            Enter your API key to access the dashboard.
          </Text>
        </Stack>

        <Card withBorder shadow="sm" padding="xl" radius="md">
          <form onSubmit={handleSubmit}>
            <Stack gap="md">
              <PasswordInput
                label="API Key"
                placeholder="Enter your API key"
                leftSection={<IconLock size={16} />}
                value={value}
                onChange={(e) => setValue(e.currentTarget.value)}
                error={error}
                autoFocus
                data-autofocus
              />
              <Button type="submit" fullWidth loading={loading} color="cyan" mt="xs">
                Connect
              </Button>
            </Stack>
          </form>
        </Card>
      </Box>
    </Center>
  );
}
