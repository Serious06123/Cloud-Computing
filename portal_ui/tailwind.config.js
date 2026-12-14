/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{js,jsx}"],
  theme: {
    extend: {
      colors: {
        slatebg: "#0b1120",
        panel: "#111827",
        panelBorder: "#1f2937",
      },
    },
  },
  plugins: [],
};
