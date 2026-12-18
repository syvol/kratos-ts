import path from "node:path";
import { defineConfig } from "vitest/config";

export default defineConfig({
  resolve: {
    alias: [
      {
        find: /^kratos-ts\/(.+)$/,
        replacement: path.resolve(import.meta.dirname, "src/$1/index.ts"),
      },
      {
        find: "kratos-ts",
        replacement: path.resolve(import.meta.dirname, "src/index.ts"),
      },
    ],
  },
  test: {
    environment: "node",
    include: ["tests/**/*.test.ts"],
    testTimeout: 20000,
  },
});
