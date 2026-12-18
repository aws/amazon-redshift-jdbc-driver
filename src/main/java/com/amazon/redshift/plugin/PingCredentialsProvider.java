package com.amazon.redshift.plugin;

import com.amazon.redshift.core.Utils;
import com.amazon.redshift.logger.LogLevel;
import com.amazon.redshift.logger.RedshiftLogger;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.http.HttpEntity;
import org.apache.http.NameValuePair;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.util.EntityUtils;
import software.amazon.awssdk.core.exception.SdkClientException;

import static java.lang.String.format;

public class PingCredentialsProvider extends SamlCredentialsProvider
{
    private static final Pattern SAML_PATTERN =
            Pattern.compile("SAMLResponse\\W+value=\"([^\"]+)\"");

    /**
     * Property for specifying partner SpId.
     */
    private static final String KEY_PARTNER_SPID = "partner_spid";

    /**
     * Used when no partner SpId was supplied. Already in encoded form.
     */
    private static final String DEFAULT_PARTNER_SPID = "urn%3Aamazon%3Awebservices";

    /**
     * String to hold value of partner SpId.
     */
    protected String m_partnerSpId;

    @Override
    public void addParameter(String key, String value)
    {
        super.addParameter(key, value);

        if (KEY_PARTNER_SPID.equalsIgnoreCase(key))
        {
            m_partnerSpId = value;
        }
    }

    @Override
    public String getPluginSpecificCacheKey() {
    	// The value as it is actually requested, so that leaving partner_spid unset and setting
    	// it to the default do not occupy two entries resolving the same thing.
    	return getRequestedPartnerSpId();
    }

    /**
     * Returns the partner SpId as it is placed in the request URL: the AWS default when none was
     * supplied and encoded otherwise.
     * <p>
     * Both the URL and the cache key are built from this, so the key always describes the
     * request that was actually made. The result is deliberately not written back to
     * {@code m_partnerSpId}: that field reaches the key through this method, so rewriting it
     * would encode the value again on every re-authentication by the same instance and make the
     * key used to store an entry differ from the key used to look it up.
     *
     * @return the partner SpId to request, never null.
     */
    private String getRequestedPartnerSpId()
    {
        if (Utils.isNullOrEmpty(m_partnerSpId))
        {
            return DEFAULT_PARTNER_SPID;
        }

        try
        {
            return URLEncoder.encode(m_partnerSpId, "UTF-8");
        }
        catch (UnsupportedEncodingException e)
        {
            // UTF-8 is required of every Java platform implementation.
            throw new IllegalStateException("UTF-8 is not available", e);
        }
    }

    @Override
    protected String getSamlAssertion() throws IOException
    {
        checkRequiredParameters();

        String uri = "https://" +
                m_idpHost + ':' + m_idpPort +
                "/idp/startSSO.ping?PartnerSpId=" + getRequestedPartnerSpId();
        List<NameValuePair> parameters = new ArrayList<NameValuePair>(5);

        try (CloseableHttpClient client = getHttpClient()) {
            if (RedshiftLogger.isEnable()) {
                m_log.logDebug("uri: {0}", uri);
            }
            validateURL(uri);
            HttpGet get = new HttpGet(uri);

            try (CloseableHttpResponse resp = client.execute(get)) {
                if (resp.getStatusLine().getStatusCode() != 200) {
                    if (RedshiftLogger.isEnable()) {
                        m_log.log(LogLevel.DEBUG, "getSamlAssertion https response:" + EntityUtils.toString(resp.getEntity()));
                    }

                    throw new IOException(
                            "Failed send request: " + resp.getStatusLine().getReasonPhrase());
                }
                HttpEntity entity = resp.getEntity();
                String body = EntityUtils.toString(entity);
                BasicNameValuePair username = null;
                BasicNameValuePair pass = null;
                String password_tag = null;

                if (RedshiftLogger.isEnable()) {
                    m_log.logDebug("body: {0}", body);
                }

                for (String inputTag : getInputTagsfromHTML(body)) {
                    String name = getValueByKey(inputTag, "name");
                    String id = getValueByKey(inputTag, "id");
                    String value = getValueByKey(inputTag, "value");

                    if (RedshiftLogger.isEnable()) {
                        m_log.logDebug("name: {0} , id: {1}", name, id);
                    }

                    if (username == null
                            && (("username".equals(id))
                            || ("pf.username".equals(id))
                            || ("username".equals(name))
                            || ("pf.username".equals(name))
                    )
                            && isText(inputTag)) {
                        username = new BasicNameValuePair(name, m_userName);
                    } else if (("pf.pass".equals(name)
                            || name.contains("pass")
                    )
                            && isPassword(inputTag)) {
                        if (pass != null) {
                            if (RedshiftLogger.isEnable()) {
                                m_log.log(LogLevel.DEBUG, format("pass field: %s " +
                                                "has conflict with field: %s",
                                        password_tag, inputTag));
                                m_log.log(LogLevel.DEBUG, body);
                            }

                            throw new IOException("Duplicate password fields on " +
                                    "login page.");
                        }
                        password_tag = inputTag;
                        pass = new BasicNameValuePair(name, m_password);
                    } else if (!Utils.isNullOrEmpty(name)) {
                        parameters.add(new BasicNameValuePair(name, value));
                    }
                }

                if (username == null) {
                    for (String inputTag : getInputTagsfromHTML(body)) {
                        String name = getValueByKey(inputTag, "name");

                        if (RedshiftLogger.isEnable()) {
                            m_log.log(LogLevel.DEBUG, format("inputTag: %s " +
                                            "has name with field: %s",
                                    inputTag, name));
                        }

                        if (("email".equals(name) || name.contains("user")
                                || name.contains("email")) && isText(inputTag)) {
                            username = new BasicNameValuePair(name, m_userName);
                        }
                    }
                }

                if (username == null || pass == null) {
                    boolean noUserName = (username == null);
                    boolean noPass = (pass == null);

                    if (RedshiftLogger.isEnable()) {
                        m_log.log(LogLevel.DEBUG, body);
                    }

                    throw new IOException("Failed to parse login form. noUserName = " + noUserName + " noPass=" + noPass);
                }

                parameters.add(username);
                parameters.add(pass);

                String action = getFormAction(body);
                if (!Utils.isNullOrEmpty(action) && action.startsWith("/")) {
                    uri = "https://" + m_idpHost + ':' + m_idpPort + action;
                }

                if (RedshiftLogger.isEnable()) {
                    m_log.logDebug("action uri: {0}", uri);
                }

                validateURL(uri);

                HttpPost post = new HttpPost(uri);
                post.setEntity(new UrlEncodedFormEntity(parameters));

                try (CloseableHttpResponse postResponse = client.execute(post)) {
                    if (postResponse.getStatusLine().getStatusCode() != 200) {
                        throw new IOException(
                                "Failed send request: " + postResponse.getStatusLine().getReasonPhrase());
                    }

                    String content = EntityUtils.toString(postResponse.getEntity());
                    Matcher matcher = SAML_PATTERN.matcher(content);
                    if (!matcher.find()) {
                        throw new IOException("Failed to retrieve SAMLAssertion.");
                    }

                    return matcher.group(1);
                }
            }
        }
        catch (GeneralSecurityException e)
        {
            throw SdkClientException.create("Failed create SSLContext.", e);
        }
    }
}
