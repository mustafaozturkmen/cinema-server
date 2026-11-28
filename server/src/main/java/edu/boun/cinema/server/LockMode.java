package edu.boun.cinema.server;

/** How BookingService takes seat locks. Only SORTED is correct; the others exist for the live demo. */
public enum LockMode {
    /** Correct: ascending seat index, tryLock(500 ms), RETRY on timeout. */
    SORTED,
    /** DEMO ONLY (--unsafe): no locks and a yield between check and set, so seats get double-booked. */
    UNSAFE,
    /** DEMO ONLY (--unordered): tap order and blocking lock(), so opposite-order holds deadlock. */
    UNORDERED
}
