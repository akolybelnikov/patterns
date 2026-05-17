package cmd

import (
	"github.com/akolybelnikov/patterns/internal/outbox"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// outboxCmd represents the outbox command
var outboxCmd = &cobra.Command{
	Use:   "outbox",
	Short: "Starts the outbox simulator",
	Long:  ``,
	Run: func(cmd *cobra.Command, args []string) {
		logger, err := zap.NewDevelopment()
		if err != nil {
			panic(err)
		}
		defer func(logger *zap.Logger) { _ = logger.Sync() }(logger)

		numPods, err := cmd.Flags().GetInt("pods")
		if err != nil {
			panic(err)
		}

		enabled, err := cmd.Flags().GetBool("enable")
		if err != nil {
			panic(err)
		}

		healthy, err := cmd.Flags().GetInt64("healthy")
		if err != nil {
			panic(err)
		}

		failure, err := cmd.Flags().GetFloat32("failure")
		if err != nil {
			panic(err)
		}

		err = outbox.New(logger, numPods, enabled, healthy, failure).Run()
		if err != nil {
			logger.Fatal("Failed to run outbox app", zap.Error(err))
		}
	},
}

func init() {
	rootCmd.AddCommand(outboxCmd)
	outboxCmd.Flags().Int("pods", 3, "Number of pods in the simulation; defaults to 3")
	outboxCmd.Flags().Bool("enable", true, "Disable outbox pattern; defaults to false")
	outboxCmd.Flags().Int64("healthy", 15, "Healthy state of Kafka; defaults to 15")
	outboxCmd.Flags().Float32("failure", 0, "DB failure rate; defaults to 0")
}
