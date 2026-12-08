package ru.downloader;

import ru.downloader.cli.ConsoleDownloader;

import java.io.IOException;

public final class App {
    private App() {
    }

    public static void main(String[] args) {
        try {
            new ConsoleDownloader().run();
        } catch (IOException exception) {
            System.err.println("Ошибка: " + exception.getMessage());
        }
    }
}
