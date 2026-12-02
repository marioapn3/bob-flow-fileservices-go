export type Attachment = {fileId: string; bindingId: string} | {legacyURL: string};
export type DeliveryGrant = {url: string; expiresInSeconds?: number};

export function useBlobFlowForWrite(purpose: string, optedIntoCanary: boolean): boolean {
  return purpose === 'chat_attachment' && optedIntoCanary;
}

export async function readAttachment(
  attachment: Attachment,
  grantForViewer: (value: {fileId: string; bindingId: string}) => Promise<DeliveryGrant>,
): Promise<string> {
  if ('legacyURL' in attachment) return attachment.legacyURL;
  return (await grantForViewer(attachment)).url;
}

export class BlobFlowClient {
  private readonly origin: string;
  private readonly serviceToken: () => Promise<string>;

  constructor(origin: string, serviceToken: () => Promise<string>) {
    this.origin = origin;
    this.serviceToken = serviceToken;
  }

  bindChat(fileId: string, ownerId: string, messageId: string): Promise<{bindingId: string}> {
    return this.call(fileId, '/bindings', 'POST', {ownerId, resourceType: 'chat_message', resourceId: messageId});
  }

  share(fileId: string, bindingId: string, viewerId: string, variant: string): Promise<DeliveryGrant> {
    return this.call(fileId, '/access', 'POST', {bindingId, viewerId, variant});
  }

  async release(fileId: string, bindingId: string): Promise<void> {
    await this.call(fileId, '/bindings/' + encodeURIComponent(bindingId), 'DELETE');
  }

  private async call<T>(fileId: string, suffix: string, method: string, body?: object): Promise<T> {
    const token = await this.serviceToken();
    const url = new URL('/internal/v1/files/' + encodeURIComponent(fileId) + suffix, this.origin);
    const response = await fetch(url, {
      method,
      headers: {Authorization: 'Bearer ' + token, 'Content-Type': 'application/json'},
      body: body === undefined ? undefined : JSON.stringify(body),
      redirect: 'error',
      signal: AbortSignal.timeout(5000),
    });
    if (!response.ok) throw new Error('Blob Flow returned HTTP ' + response.status);
    return response.status === 204 ? undefined as T : response.json();
  }
}

