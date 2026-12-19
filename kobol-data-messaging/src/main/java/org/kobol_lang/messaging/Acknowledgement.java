package org.kobol_lang.messaging;

/** The consumer's explicit decision for one delivered message. */
public enum Acknowledgement {

    /** The business work committed. Acknowledge and remove the message. */
    ACK,

    /** The work can succeed later. Retry until the configured attempt limit. */
    RETRY,

    /** The work cannot succeed. Send the message to the dead-letter queue. */
    REJECT
}
