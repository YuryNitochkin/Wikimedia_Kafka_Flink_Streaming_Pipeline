package com.portfolio.flink;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;


@JsonIgnoreProperties(ignoreUnknown = true)
public class WikimediaEvent {

    @JsonProperty("server_name")
    private String serverName;

    @JsonProperty("length")
    private Length length;

    @JsonProperty("bot")
    private boolean bot;

    @JsonProperty("type")
    private String type;

    @JsonProperty("namespace")
    private int namespace;

    @JsonProperty("user")
    private String user;

    @JsonProperty("timestamp")
    private long timestamp; // Unix секунды

    // Пустой конструктор обязателен для Jackson
    public WikimediaEvent() {}

    // Геттеры
    public String getServerName() { return serverName; }
    public boolean isBot() { return bot; }
    public String getType() { return type; }
    public int getNamespace() { return namespace; }
    public String getUser() { return user; }
    public long getTimestamp() { return timestamp; }

    // Сеттеры (Jackson использует их или поля)
    public void setServerName(String serverName) { this.serverName = serverName; }
    public void setBot(boolean bot) { this.bot = bot; }
    public void setType(String type) { this.type = type; }
    public void setNamespace(int namespace) { this.namespace = namespace; }
    public void setUser(String user) { this.user = user; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }


    public static class Length {
        @JsonProperty("old")
        public Integer oldLength; // Используем Integer, чтобы можно было проверить на null

        @JsonProperty("new")
        public Integer newLength;
    }

    // Геттер для length
    public Length getLength() { return length; }
    public void setLength(Length length) { this.length = length; }

    @Override
    public String toString() {
        return "WikimediaEvent{server='" + serverName + "', bot=" + bot +
               ", type='" + type + "', ns=" + namespace + ", user='" + user + "'}";
    }
}