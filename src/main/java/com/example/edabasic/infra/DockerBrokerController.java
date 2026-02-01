package com.example.edabasic.infra;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * DEV-ONLY controller to stop Kafka broker containers through Docker CLI.
 *
 * <p><b>WARNING:</b> Do NOT enable in production environments. Mounting docker.sock gives
 * root-equivalent control over the host.
 */
@Component
public class DockerBrokerController {

    private static final Logger log = LoggerFactory.getLogger(DockerBrokerController.class);

    private final boolean enabled;
    private final String allowedPrefix;

    public DockerBrokerController(
            @Value("${dev.docker-control.enabled:false}") boolean enabled,
            @Value("${dev.docker-control.allowed-container-prefix:}") String allowedPrefix
    ) {
        this.enabled = enabled;
        this.allowedPrefix = allowedPrefix;
    }

    /**
     * Stops a docker container by name (must match allowedPrefix).
     *
     * @param containerName docker container name
     * @return docker output
     */
    public String stopContainer(String containerName) {
        if (!enabled) {
            throw new IllegalStateException("Docker control is disabled. Enable dev.docker-control.enabled=true");
        }
        if (allowedPrefix == null || allowedPrefix.isBlank() || !containerName.startsWith(allowedPrefix)) {
            throw new IllegalArgumentException("Container name is not allowed by prefix policy: " + containerName);
        }

        return exec(List.of("docker", "stop", containerName));
    }

    private String exec(List<String> cmd) {
        try {
            Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            StringBuilder out = new StringBuilder();
            try (BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                br.lines().forEach(line -> out.append(line).append('\n'));
            }
            int code = p.waitFor();
            log.info("Docker cmd={} exitCode={} output={}", cmd, code, out.toString().trim());
            if (code != 0) {
                throw new IllegalStateException("Docker command failed: " + out);
            }
            return out.toString().trim();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to execute docker command: " + cmd, e);
        }
    }
}
