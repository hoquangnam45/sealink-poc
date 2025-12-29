package com.cdc.poc.client;

import com.cdc.poc.model.SingleMessage;
import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import org.eclipse.microprofile.rest.client.inject.RegisterRestClient;

import java.util.List;

@Path("/messages")
@RegisterRestClient(configKey = "gateway-api")
public interface GatewayClient {
    @POST
    @Consumes("application/json")
    @Produces("application/json")
    Uni<String> sendBatch(List<SingleMessage> batchRequest);
}
