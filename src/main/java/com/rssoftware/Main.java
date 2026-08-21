package com.rssoftware;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.Builder;
import lombok.Data;
import lombok.extern.jackson.Jacksonized;

import java.io.IOException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.concurrent.atomic.AtomicInteger;

//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class Main {
    static void main() throws JsonProcessingException {


        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        LocalDateTime now = LocalDateTime.now(ZoneId.systemDefault());
        boolean printed = false;
        for(int i=0; i< 10;i++) {
            String obj = objectMapper.writeValueAsString(POJO.builder()
                    .localDateTime(now)
                    .localDateTime1(now)
                    .localDateTime2(now)
                    .localDateTime3(now)
                    .timestamp(Timestamp.valueOf(now)).build());
            if(!printed) {
                IO.println(obj);
                printed= true;
            }
        }

    }

    @Data
    @Builder
    @Jacksonized
    @JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
    static class POJO {
        @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS")
        private LocalDateTime localDateTime1;

        @JsonSerialize(using = LocalDateTimeSerializer.class)
        private LocalDateTime localDateTime2;

        @JsonSerialize(using = LocalDateTimeSerializer.class)
        private LocalDateTime localDateTime3;

        private LocalDateTime localDateTime;
        private Timestamp timestamp;

    }

//    @Slf4j
    static class LocalDateTimeSerializer extends JsonSerializer<LocalDateTime> {

        static ZoneId zone = ZoneId.of(System.getProperty("user.timezone", ZoneId.systemDefault().toString()));;
        private static final AtomicInteger ATOMIC_INTEGER = new AtomicInteger();
        LocalDateTimeSerializer() {
            IO.println("instance:{}"+ATOMIC_INTEGER.incrementAndGet());
        }
        @Override
        public void serialize(LocalDateTime value, JsonGenerator gen, SerializerProvider serializers) throws IOException {
            long epochMillis = convertLocalDateTimeToLong(value);
//            IO.println("Serializing LocalDateTime: {} to epoch millis: {}"+ value +" "+ epochMillis);
            gen.writeNumber(epochMillis);
        }

        public static long convertLocalDateTimeToLong(LocalDateTime value) {
            return value.atZone(zone).toInstant().toEpochMilli();
        }


    }
}
