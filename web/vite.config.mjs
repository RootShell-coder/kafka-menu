import { defineConfig } from "vite";

const apiProxy = process.env.KAFKAMENU_API_PROXY || "http://127.0.0.1:8080";

export default defineConfig({
  root: ".",
  publicDir: false,
  build: {
    outDir: "assets/static",
    emptyOutDir: true,
    sourcemap: false,
    rollupOptions: {
      input: "index.html",
      output: {
        entryFileNames: (chunkInfo) => (chunkInfo.name === "index" ? "js/main.js" : "js/[name].js"),
        chunkFileNames: "js/[name]-[hash].js",
        assetFileNames: (assetInfo) => {
          if (assetInfo.name?.endsWith(".css")) {
            return "styles.css";
          }
          return "assets/[name]-[hash][extname]";
        },
      },
    },
  },
  server: {
    port: 5173,
    proxy: {
      "/api": apiProxy,
      "/auth": apiProxy,
    },
  },
});
