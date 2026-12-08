package com.amith.webhooks.producer.web;

import com.amith.webhooks.common.model.Event;
import com.amith.webhooks.producer.queue.QueueService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventController.class)
@DisplayName("POST /events")
class EventControllerTest {

    private static final String VALID_ID = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
    private static final String SAFE_URL = "https://8.8.8.8/webhooks";

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private QueueService queueService;

    private String body(String eventId, String subscriberUrl, String payload) {
        return """
                {"event_id":"%s","subscriber_url":"%s","payload":"%s"}
                """.formatted(eventId, subscriberUrl, payload);
    }

    @Nested
    @DisplayName("accepted events")
    class Accepted {

        @Test
        void goodEventReturns202AndEnqueuesOnce() throws Exception {
            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body(VALID_ID, SAFE_URL, "hello")))
                    .andExpect(status().is(202))
                    .andExpect(jsonPath("$.event_id").value(VALID_ID))
                    .andExpect(jsonPath("$.status").value("accepted"));

            ArgumentCaptor<Event> captor = ArgumentCaptor.forClass(Event.class);
            verify(queueService, times(1)).enqueue(captor.capture());

            Event enqueued = captor.getValue();
            assertThat(enqueued.eventId()).isEqualTo(VALID_ID);
            assertThat(enqueued.subscriberUrl()).isEqualTo(SAFE_URL);
            assertThat(enqueued.payload()).isEqualTo("hello");
        }

        @ParameterizedTest
        @ValueSource(strings = {
                "HTTPS://8.8.8.8/webhooks",
                "HTTP://8.8.8.8/webhooks",
                "HtTpS://8.8.8.8/webhooks"
        })
        void caseInsensitiveSchemesAreAccepted(String url) throws Exception {
            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body(VALID_ID, url, "hello")))
                    .andExpect(status().isAccepted());

            verify(queueService, times(1)).enqueue(any(Event.class));
        }

        @Test
        void enqueueFailureReturns500WithoutLeakingInternals() throws Exception {
            doThrow(new RuntimeException("redis unreachable at 10.0.0.7:6379"))
                    .when(queueService).enqueue(any(Event.class));

            String responseBody = mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body(VALID_ID, SAFE_URL, "hello")))
                    .andExpect(status().isInternalServerError())
                    .andExpect(jsonPath("$.message").value("An unexpected error occurred"))
                    .andReturn().getResponse().getContentAsString();

            assertThat(responseBody).doesNotContain("redis", "10.0.0.7", "RuntimeException");
            verify(queueService, times(1)).enqueue(any(Event.class));
        }

        @Test
        void duplicateEventReturns409Conflict() throws Exception {
            doThrow(new DuplicateEventException(VALID_ID))
                    .when(queueService).enqueue(any(Event.class));

            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body(VALID_ID, SAFE_URL, "hello")))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.status").value(409))
                    .andExpect(jsonPath("$.message").value("Event has already been accepted"));
        }
    }

    @Nested
    @DisplayName("rejected by @Valid before SSRF or queue")
    class RejectedByValidation {

        @Test
        void badEventIdReturns400AndNeverEnqueues() throws Exception {
            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body("not-a-uuid", SAFE_URL, "hello")))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.field_errors.event_id").value("event_id must be a UUID"));

            verify(queueService, never()).enqueue(any());
        }

        @Test
        void multipleInvalidFieldsAreAllReportedInSnakeCase() throws Exception {
            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body("nope", "ftp://8.8.8.8/x", "")))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.field_errors.event_id").exists())
                    .andExpect(jsonPath("$.field_errors.subscriber_url").exists())
                    .andExpect(jsonPath("$.field_errors.payload").exists());

            verify(queueService, never()).enqueue(any());
        }

        @Test
        void malformedJsonReturnsClean400() throws Exception {
            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"event_id\": "))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.message").value("Malformed or unreadable JSON request body"));

            verify(queueService, never()).enqueue(any());
        }
    }

    @Nested
    @DisplayName("rejected by SSRF gate")
    class RejectedBySsrfGate {

        @ParameterizedTest
        @ValueSource(strings = {
                "http://169.254.169.254/latest/meta-data/",
                "http://127.0.0.1/hook",
                "http://10.0.0.5/hook",
                "http://192.168.1.10/hook",
                "http://172.16.0.9/hook",
                "http://0.0.0.0/hook",
                "http://100.64.0.1/hook",
                "http://[fc00::1]/hook",
                "http://[::1]/hook",
                "http://real-subscriber.com@127.0.0.1/hook"
        })
        void hostileUrlsAreRefusedAndNeverEnqueued(String hostileUrl) throws Exception {
            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body(VALID_ID, hostileUrl, "hello")))
                    .andExpect(status().isBadRequest());

            verify(queueService, never()).enqueue(any());
        }

        @Test
        void differentBlockedUrlsReturnByteIdenticalReplies() throws Exception {
            String metadata = refusalWithoutTimestamp("http://169.254.169.254/latest/meta-data/");
            String privateNet = refusalWithoutTimestamp("http://10.0.0.5/hook");

            assertThat(metadata).doesNotContain("169.254").contains("subscriber_url is not an allowed destination");
            assertThat(metadata).isEqualTo(privateNet);
        }

        @Test
        void validationMasksSsrfWhenEventIdIsInvalid() throws Exception {
            mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body("22222222-2222-2222-2222-22222222222",
                                    "http://169.254.169.254/latest/meta-data/", "hello")))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.field_errors.event_id").exists())
                    .andExpect(jsonPath("$.field_errors.subscriber_url").doesNotExist());

            verify(queueService, never()).enqueue(any());
        }

        private String refusalWithoutTimestamp(String url) throws Exception {
            return mockMvc.perform(post("/events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body(VALID_ID, url, "hello")))
                    .andExpect(status().isBadRequest())
                    .andReturn().getResponse().getContentAsString()
                    .replaceAll("\"timestamp\":\"[^\"]*\"", "");
        }
    }

    @Nested
    @DisplayName("framework handlers preserved")
    class FrameworkHandlers {

        @Test
        void wrongMethodIs405AndUnknownPathIs404() throws Exception {
            mockMvc.perform(get("/events")).andExpect(status().isMethodNotAllowed());
            mockMvc.perform(post("/not-events")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body(VALID_ID, SAFE_URL, "hello")))
                    .andExpect(status().isNotFound());

            verify(queueService, never()).enqueue(any());
        }
    }
}
