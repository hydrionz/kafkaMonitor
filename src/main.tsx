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
// 首帧先按系统浅/深色渲染，避免设置加载前的主题闪烁；settings.theme 加载后由 store 覆盖
document.documentElement.dataset.theme = window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
