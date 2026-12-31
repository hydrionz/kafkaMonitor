import React from "react";
import ReactDOM from "react-dom/client";
import App from "./app/App";
import appIconUrl from "./assets/app-icon.svg";
import "./styles/global.css";

const favicon = document.createElement("link");
favicon.rel = "icon";
favicon.type = "image/svg+xml";
favicon.href = appIconUrl;
document.head.appendChild(favicon);

document.title = "Kafka Monitor";

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
