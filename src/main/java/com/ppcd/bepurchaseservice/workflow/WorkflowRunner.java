package com.ppcd.bepurchaseservice.workflow;

import com.ppcd.bepurchaseservice.processor.StreamProcessor;
import com.ppcd.bepurchaseservice.processor.StreamProcessorRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.pekko.Done;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.kafka.CommitterSettings;
import org.apache.pekko.kafka.ConsumerMessage.CommittableMessage;
import org.apache.pekko.kafka.ConsumerSettings;
import org.apache.pekko.kafka.Subscriptions;
import org.apache.pekko.kafka.javadsl.Committer;
import org.apache.pekko.kafka.javadsl.Consumer;
import org.apache.pekko.stream.Materializer;
import org.apache.pekko.stream.SystemMaterializer;
import org.apache.pekko.stream.javadsl.Source;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletionStage;

@Component
public class WorkflowRunner {

    private final StreamProcessorRegistry registry;

    public WorkflowRunner(StreamProcessorRegistry registry) {
        this.registry = registry;
    }

    public void runWorkflow(WorkflowDefinition def, String bootstrap, String groupId) {
        ActorSystem system = ActorSystem.create(def.getName() + "-system");
        Materializer materializer = SystemMaterializer.get(system).materializer();

        StreamProcessor processor = registry.get(def.getProcessorName());

        ConsumerSettings<String, String> consumerSettings =
                ConsumerSettings.create(system, new StringDeserializer(), new StringDeserializer())
                        .withBootstrapServers(bootstrap)
                        .withGroupId(groupId + "-" + def.getName())
                        .withProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Source<CommittableMessage<String, String>, Consumer.Control> source =
                Consumer.committableSource(consumerSettings, Subscriptions.topics(def.getInputTopic()));

        CompletionStage<Done> done = source
                .map(msg -> {
                    processor.process(msg);
                    return msg.committableOffset();
                })
                .toMat(Committer.sink(CommitterSettings.create(system)), (ctrl, d) -> d)
                .run(materializer);

        done.thenRun(() -> System.out.println(def.getName() + " workflow running."));
    }
}