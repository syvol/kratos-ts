import { Header, Kind, type Transporter } from "../index.js";

export interface HTTPTransportInit {
  endpoint: string;
  operation: string;
  requestHeader?: Header;
  replyHeader?: Header;
  pathTemplate?: string;
  method?: string;
  request?: Request;
}

/**
 * HTTP transport context implementation matching go-kratos/transport/http/transport.go.
 */
export class HTTPTransport implements Transporter {
  readonly kind: Kind = Kind.HTTP;
  readonly endpoint: string;
  operation: string;
  readonly requestHeader: Header;
  replyHeader: Header;
  pathTemplate: string;
  readonly method: string;
  request?: Request;

  constructor(init: HTTPTransportInit) {
    this.endpoint = init.endpoint;
    this.operation = init.operation;
    this.requestHeader = init.requestHeader ?? new Header();
    this.replyHeader = init.replyHeader ?? new Header();
    this.pathTemplate = init.pathTemplate ?? "";
    this.method = (init.method ?? "").toUpperCase();
    this.request = init.request;
  }
}
