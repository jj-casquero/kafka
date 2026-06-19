package com.cybersecurity.detector;


public class LoginEvent {
    private String ipAddress;
    private String username;
    private boolean isSuccess;
    private long timestamp;
   
    public LoginEvent() {}

    public LoginEvent(String ipAddress, String username, boolean isSuccess, long timestamp) {
        this.ipAddress = ipAddress;
        this.username = username;
        this.isSuccess = isSuccess;
        this.timestamp = timestamp;
    }

    public String getIpAddress() { return ipAddress; }
    public void setIpAddress(String ipAddress) { this.ipAddress = ipAddress; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public boolean isSuccess() { return isSuccess; }
    public void setSuccess(boolean success) { this.isSuccess = success; }
    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
}
