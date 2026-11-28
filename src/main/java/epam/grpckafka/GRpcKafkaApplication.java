package epam.grpckafka;

import epam.grpckafka.grpc.GrpcServer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

@SpringBootApplication
public class GRpcKafkaApplication {

    public static void main(String[] args) throws InterruptedException {
        try (ConfigurableApplicationContext context = SpringApplication.run(GRpcKafkaApplication.class, args)) {
            context.getBean(GrpcServer.class).awaitTermination();
        }
    }

}
