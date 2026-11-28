package com.shopify.metering.reading;

/** The record can never become valid by retrying; it goes to the dead-letter topic. */
public class InvalidReadingException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** Low-cardinality code used as a metric tag and in the DLT headers. */
    private final String reason;

    public InvalidReadingException(String reason, String message) {
        super(message);
        this.reason = reason;
    }

    public InvalidReadingException(String reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public String getReason() {
        return reason;
    }
}
