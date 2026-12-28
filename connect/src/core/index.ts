import type { Express } from "express"

export interface Logger {
  /** One string only: pino drops extra arguments that the message has no placeholder for. */
  info: (message: string) => void
}

export interface IAppService {
  app: Express,
  logger: Logger
}
