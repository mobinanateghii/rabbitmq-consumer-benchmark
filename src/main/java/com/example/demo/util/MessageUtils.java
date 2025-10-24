package com.example.demo.util;

import org.springframework.stereotype.Service;

import java.text.SimpleDateFormat;
import java.util.Date;

@Service
public class MessageUtils {

    public static String formatTimestamp(long epochMillis) {
        return new SimpleDateFormat("HH:mm:ss.SSS").format(new Date(epochMillis));
    }

    public static String cleanMessage(String text) {
        return text == null ? "" : text.replaceAll("[\\r\\n,]", " ");
    }

}
