package com.customer.events.config;


import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;

public class NativeThreadEngine {
    // A single, shared Netty EventLoop Group for all network I/O multiplexing
    private static final NioEventLoopGroup SHARED_EVENT_LOOP = new NioEventLoopGroup(
            Runtime.getRuntime().availableProcessors() * 2,
            new DefaultThreadFactory("native-io-pool")
    );

    public static NioEventLoopGroup getSharedEventLoop() {
        return SHARED_EVENT_LOOP;
    }
}

