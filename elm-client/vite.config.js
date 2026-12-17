import { defineConfig } from 'vite';
import elm from 'vite-plugin-elm';

export default defineConfig({
  // served below /.statser/ by the backend
  base: './',
  plugins: [elm()],
  server: {
    port: 3030,
    proxy: {
      '/.statser': 'http://localhost:8080',
    },
  },
});
