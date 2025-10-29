package com.a7bari.eventCollector.model;

import jakarta.validation.constraints.*;
import lombok.Data;

@Data
public class RawEvent {

    @NotNull
    private CharSequence eventId;

    @NotNull
    @Positive                                 // must be > 0
    private Integer siteId;

    private Boolean recordingFlag = false;

    @Size(max = 32)
    private String cacheBuster;

    /** Client-side timestamp (epoch-ms). */
    @NotNull
    @Positive
    @PastOrPresent
    private Long clientTs;

    @NotBlank
    @Size(max = 64)
    private String visitorId;


    @Size(max = 64)
    private String userId;

    @NotBlank
    @Size(max = 2048)
    private String pageUrl;

    @Size(max = 2048)
    private String referrerUrl;

    private String collectorIp;

    private String userAgent;

    @Size(max = 256)
    private String actionName;

    @Size(max = 64)
    private String eventCategory;

    @Size(max = 64)
    private String eventAction;

    @Size(max = 64)
    private String eventLabel;

    @DecimalMin(value = "0.0", inclusive = true)
    private Double eventValue;

    /* ---------- Error payload ---------- */

    @Size(max = 512)
    private String errorMessage;


    @Size(max = 2048)
    private String errorUrl;

    @Min(1)
    private Integer errorLine;

    @Min(0)
    private Integer errorColumn;

    @Size(max = 4096)
    private String errorStack;

    /* ---------- Performance metrics ---------- */

    @PositiveOrZero
    private Integer perfNetworkMs;

    @PositiveOrZero
    private Integer perfServerMs;

    @PositiveOrZero
    private Integer perfTransferMs;

    @PositiveOrZero
    private Integer perfDomInteractiveMs;

    @PositiveOrZero
    private Integer perfDomCompleteMs;

    @PositiveOrZero
    private Integer perfOnloadMs;
}
