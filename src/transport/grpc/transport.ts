import type { NodeFilter } from "../../selector/base.js";
import { Header, Kind, type Transporter } from "../index.js";

export interface GRPCTransportInit {
  endpoint: string;
  operation: string;
  requestHeader?: Header;
  replyHeader?: Header;
  nodeFilters?: readonly NodeFilter[];
}

/**
 * gRPC transport context implementation matching go-kratos/transport/grpc/transport.go.
 */
export class GRPCTransport implements Transporter {
  readonly kind: Kind = Kind.GRPC;
  readonly endpoint: string;
  readonly operation: string;
  readonly requestHeader: Header;
  readonly replyHeader: Header;
  readonly nodeFilters: NodeFilter[];

  constructor(init: GRPCTransportInit) {
    this.endpoint = init.endpoint;
    this.operation = init.operation;
    this.requestHeader = init.requestHeader ?? new Header();
    this.replyHeader = init.replyHeader ?? new Header();
    this.nodeFilters = init.nodeFilters ? [...init.nodeFilters] : [];
  }
}
