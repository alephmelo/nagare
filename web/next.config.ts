import type { NextConfig } from "next";

const isDev = process.env.NODE_ENV === "development";

const nextConfig: NextConfig = {
  // Only export static HTML in production
  output: isDev ? undefined : "export",
  trailingSlash: true,
  experimental: {
    optimizePackageImports: [
      "@mantine/core",
      "@mantine/hooks",
      "@mantine/charts",
      "@tabler/icons-react",
    ],
  },

  // Proxy API requests to the Go backend during development
  rewrites: isDev
    ? async () => [
        {
          source: "/api/:path*",
          destination: "http://localhost:8080/api/:path*",
        },
      ]
    : undefined,
};

export default nextConfig;
