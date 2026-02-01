package com.example.edabasic.api;

import com.example.edabasic.infra.DockerBrokerController;
import io.swagger.v3.oas.annotations.Operation;
import org.springframework.web.bind.annotation.*;

/**
 * DEV-ONLY API to simulate broker failures for observing rebalancing in logs.
 */
@RestController
@RequestMapping("/api/v1/cluster")
public class ClusterControlController {

    private final DockerBrokerController docker;

    public ClusterControlController(DockerBrokerController docker) {
        this.docker = docker;
    }

    @Operation(summary = "DEV-ONLY: stop a docker container (e.g. a Kafka broker) by name")
    @PostMapping("/containers/{name}/stop")
    public String stop(@PathVariable("name") String containerName) {
        return docker.stopContainer(containerName);
    }
}
