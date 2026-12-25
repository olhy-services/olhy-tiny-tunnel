import "@fontsource-variable/geist-mono";
import ReactDOM from "react-dom/client";
import App from "./App";
import "./index.css";

const root = document.getElementById("root");
if (root) {
  ReactDOM.hydrateRoot(root, <App />);
}
