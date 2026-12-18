package com.amazon.redshift.plugin;

import com.amazon.redshift.core.Utils;
import com.amazon.redshift.logger.LogLevel;
import com.amazon.redshift.logger.RedshiftLogger;
import com.amazon.redshift.plugin.utils.CacheKeyEncoder;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.util.EntityUtils;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import software.amazon.awssdk.core.exception.SdkClientException;

public class OktaCredentialsProvider extends SamlCredentialsProvider
{
    private static final String KEY_APP_URL = "app_id";
    private static final String KEY_APP_NAME = "app_name";

    /** Used when no app_name was supplied. */
    private static final String DEFAULT_APP_NAME = "amazon_aws";

    protected String m_app_id;
    protected String m_app_name;

    @Override
    public void addParameter(String key, String value)
    {
        super.addParameter(key, value);
        if (KEY_APP_URL.equalsIgnoreCase(key))
        {
            m_app_id = value;
        }
        if (KEY_APP_NAME.equalsIgnoreCase(key))
        {
            m_app_name = value;
        }
    }
    
    @Override
    public String getPluginSpecificCacheKey() {
    	return CacheKeyEncoder.encode(Arrays.<Object>asList(
    			m_app_id,
    			// The value as it is actually requested, so that leaving app_name unset and
    			// setting it to the default do not occupy two entries resolving the same thing.
    			getRequestedAppName()));
    }

    /**
     * Returns the app name as it is placed in the request URL: defaulted when none was supplied
     * and encoded otherwise.
     * <p>
     * Both the URL and the cache key are built from this, so the key always describes the
     * request that was actually made. The result is deliberately not written back to
     * {@code m_app_name}: that field reaches the key through this method, so rewriting it would
     * encode the value again on every re-authentication by the same instance and make the key
     * used to store an entry differ from the key used to look it up.
     *
     * @return the app name to request, never null.
     */
    private String getRequestedAppName()
    {
        if (Utils.isNullOrEmpty(m_app_name))
        {
            return DEFAULT_APP_NAME;
        }

        try
        {
            return URLEncoder.encode(m_app_name, "UTF-8");
        }
        catch (UnsupportedEncodingException e)
        {
            // UTF-8 is required of every Java platform implementation.
            throw new IllegalStateException("UTF-8 is not available", e);
        }
    }
    

    @Override
    protected String getSamlAssertion() throws IOException {
        checkRequiredParameters();
        if (Utils.isNullOrEmpty(m_app_id)) {
            throw new IOException("Missing required property: " + KEY_APP_URL);
        }

        try (CloseableHttpClient httpClient = getHttpClient()) {
            String strOktaSessionToken = oktaAuthentication(httpClient);
            return handleSamlAssertion(httpClient, strOktaSessionToken);
        } catch (GeneralSecurityException e) {
            throw SdkClientException.create("Failed create SSLContext.", e);
        }
    }

    /**
     * Authenticates users credentials via Okta, return Okta session token.
     */
    private String oktaAuthentication(CloseableHttpClient httpClient) throws IOException {
        ObjectMapper mapper = new ObjectMapper();

        //HTTP Post request to Okta API for session token
        String uri = "https://" + m_idpHost + "/api/v1/authn";

        if (RedshiftLogger.isEnable()) {
            m_log.logDebug("uri: {0}", uri);
        }

        validateURL(uri);

        HttpPost httpost = new HttpPost(uri);
        httpost.addHeader("Accept", "application/json");
        httpost.addHeader("Content-Type", "application/json");
        httpost.addHeader("Cache-Control", "no-cache");

        //construction of JSON request
        Map<String,String> creds = new HashMap<String,String>();
        creds.put("username", m_userName);
        creds.put("password", m_password);

        try (StringWriter writer = new StringWriter()) {
            mapper.writeValue(writer, creds);
            StringEntity entity = new StringEntity(writer.toString(), "UTF-8");
            entity.setContentType("application/json");
            httpost.setEntity(entity);

            try (CloseableHttpResponse responseAuthenticate = httpClient.execute(httpost)) {
                String content = EntityUtils.toString(responseAuthenticate.getEntity());

                if (RedshiftLogger.isEnable()) {
                    String maskedContent = content.replaceAll(getRegexForJsonKey("sessionToken"), "$1***masked***\"");
                    maskedContent = maskedContent.replaceAll(getRegexForJsonKey("id"), "$1***masked***\"");
                    maskedContent = maskedContent.replaceAll(getRegexForJsonKey("passwordChanged"), "$1***masked***\"");
                    m_log.log(LogLevel.DEBUG, "oktaAuthentication https response:" + maskedContent);
                }

                StatusLine statusLine = responseAuthenticate.getStatusLine();
                int requestStatus = statusLine.getStatusCode();

                if (requestStatus != 200) {
                    throw new IOException(statusLine.getReasonPhrase());
                }

                //Retrieve and parse the Okta response for session token
                JsonNode json = mapper.readTree(content);

                if ("SUCCESS".equals(json.get("status").asText())) {
                    return json.get("sessionToken").asText();
                }
                throw new IOException("No session token in the response.");
            }
        }
    }

    /**
     * Retrieves SAML assertion from Okta containing AWS roles.
     */
    private String handleSamlAssertion(CloseableHttpClient httpClient, String oktaSessionToken) throws IOException
    {
        String oktaAWSAppUrl = "https://" + m_idpHost + "/home/" + getRequestedAppName() + "/" + m_app_id;
        String oktaAWSAppUrlWithToken = oktaAWSAppUrl + "?onetimetoken=" + oktaSessionToken;
        
        if (RedshiftLogger.isEnable())
      		m_log.logDebug("oktaAWSAppUrl: {0}", oktaAWSAppUrl);
        
        validateURL(oktaAWSAppUrlWithToken);
        HttpGet httpget = new HttpGet(oktaAWSAppUrlWithToken);
        CloseableHttpResponse responseSAML = httpClient.execute(httpget);

        int requestStatus = responseSAML.getStatusLine().getStatusCode();
        if (requestStatus != 200)
        {
            throw new RuntimeException("Failed : HTTP error code : " + responseSAML.getStatusLine().getStatusCode()
                + " : Reason : " + responseSAML.getStatusLine().getReasonPhrase());
        }

        String body = EntityUtils.toString(responseSAML.getEntity());
        
        if (RedshiftLogger.isEnable())
      		m_log.logDebug("body: {0}", sanitizeResponseBody(body));
        
        for (String inputTags : getInputTagsfromHTML(body)) {
            String name = getValueByKey(inputTags, "name");
            String value = getValueByKey(inputTags, "value");
            
            if (RedshiftLogger.isEnable())
          		m_log.logDebug("name: {0}", name);
            
            if ("SAMLResponse".equalsIgnoreCase(name))
            {
                return value.replace("&#x2b;", "+").replace("&#x3d;", "=");
            }
        }
        throw new IOException("Failed to retrieve SAMLAssertion.");
    }

    private String sanitizeResponseBody(String response) {
        Document document = Jsoup.parse(response);
        // find input tag with name as SAMLResponse
        Element samlElement = document.selectFirst("input[name=SAMLResponse]");

        if(samlElement != null) {
            samlElement.val("***masked***"); // mask the value attribute for this element
            return document.toString();
        }
        return response;
    }
}
