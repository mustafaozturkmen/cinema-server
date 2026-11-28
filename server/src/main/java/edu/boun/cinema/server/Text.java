package edu.boun.cinema.server;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;

/** Percent-encoding of free text on the wire (spaces as %20, so no space, ',' or ':' appears). */
final class Text {
    private Text() {}

    static String enc(String s) { return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20"); }
}
