package com.a7bari.eventCollector.model;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.List;

@Data
public class RawSession {

    public RawSession() {
        this.events = new ArrayList<>();
    }

    private String sessionId;

    private String visitorId;

    private String DisplayTime;

    private Long startTs;


    private List<String> events;
}
