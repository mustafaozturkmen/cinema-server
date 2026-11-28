package edu.boun.cinema.server;

/** Catalog entry. Title and genre are free text (percent-encoded on the wire). */
public record Movie(String id, String title, String genre, int minutes, String theme) {}
